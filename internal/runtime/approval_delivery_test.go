package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type approvalTarget struct {
	*fakeRouterSlot
	fail error
}

func (s *approvalTarget) Send(ctx context.Context, payload []byte) error {
	if s.fail != nil {
		return s.fail
	}
	return s.fakeRouterSlot.Send(ctx, payload)
}

func approvalPool(t *testing.T) (*ACPPool, *approvalTarget) {
	t.Helper()
	routes := newFakeACPRouteStore("conn")
	routes.seedRoute(ACPRoute{ConnectionID: "conn", NativeSessionID: "native", BoundSlotID: "slot", BoundProcessEpoch: "one", Version: 1, ResumeParams: []byte(`{"cwd":"/work"}`)})
	p := NewACPPool("conn", routes)
	slot := &approvalTarget{fakeRouterSlot: newFakeRouterSlot("slot", "one", 0)}
	p.UpsertSlot(slot)
	return p, slot
}

func approvalAsk(t *testing.T, p *ACPPool, epoch, nativeID string) json.RawMessage {
	t.Helper()
	var sent []byte
	detach := p.AttachOutputSink(ACPRouterOutputSinkFunc(func(_ context.Context, _ string, data []byte) error {
		sent = data
		return nil
	}))
	defer detach()
	request := fmt.Sprintf(`{"jsonrpc":"2.0","method":"session/request_permission","id":%s,"params":{"sessionId":"native"},"extension":9007199254740993}`, nativeID)
	require.NoError(t, p.HandleSlotFrame(t.Context(), "slot", epoch, []byte(request)))
	msg, ok := parseACPRPCMessage(sent)
	require.True(t, ok)
	assert.Contains(t, string(sent), "9007199254740993")
	return msg.ID
}

func approvalAnswer(id json.RawMessage) []byte {
	return []byte(fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"result":{"outcome":{"outcome":"selected","optionId":"allow-once"}},"extension":9007199254740993}`, id))
}

func TestPermissionDeliveryGivenWriteFailureThenRetryKeepsOriginalCorrelation(t *testing.T) {
	p, slot := approvalPool(t)
	ctx := withACPTurnID(t.Context(), "turn")
	require.NoError(t, p.HandleManagerFrame(ctx, []byte(`{"jsonrpc":"2.0","method":"session/prompt","params":{"sessionId":"native"},"id":8}`)))
	id := approvalAsk(t, p, "one", "11")
	assert.NotEqual(t, "11", string(id))
	assert.Equal(t, string(id), string(p.RuntimeSnapshot().ActiveTurns[0].PendingApprovalID))
	slot.fail = errors.New("pre-write")
	answer := approvalAnswer(id)
	require.ErrorIs(t, p.HandleManagerFrameForSession(ctx, "native", answer), slot.fail)
	assert.Len(t, p.router.pendingWorkerReqs, 1)
	slot.fail = nil
	require.NoError(t, p.HandleManagerFrameForSession(ctx, "native", answer))
	require.Len(t, slot.writes, 2)
	assert.JSONEq(t, string(approvalAnswer(json.RawMessage("11"))), string(slot.writes[1]))
	assert.Contains(t, string(slot.writes[1]), "9007199254740993")
	assert.Empty(t, p.router.pendingWorkerReqs)
	assert.Equal(t, SessionRuntimeRunning, p.RuntimeSnapshot().ActiveTurns[0].RuntimeStatus)
}

func TestPermissionDeliveryGivenReusedNativeIDThenLateAnswerCannotReachNewRequest(t *testing.T) {
	p, slot := approvalPool(t)
	for _, native := range []string{`"abc"`, "7"} {
		first := approvalAsk(t, p, "one", native)
		require.NoError(t, p.HandleManagerFrameForSession(t.Context(), "native", approvalAnswer(first)))
		next := approvalAsk(t, p, "one", native)
		assert.NotEqual(t, string(first), string(next))
		require.Error(t, p.HandleManagerFrameForSession(t.Context(), "native", approvalAnswer(first)))
		require.Error(t, p.HandleManagerFrameForSession(t.Context(), "native", approvalAnswer(json.RawMessage(native))))
		require.NoError(t, p.HandleManagerFrameForSession(t.Context(), "native", approvalAnswer(next)))
		assert.JSONEq(t, string(approvalAnswer(json.RawMessage(native))), string(slot.writes[len(slot.writes)-1]))
	}
	assert.Equal(t, 4, slot.writeCount())
}

func TestPermissionDeliveryGivenConcurrentAnswersThenOnlyOneReachesWorker(t *testing.T) {
	p, slot := approvalPool(t)
	answer := approvalAnswer(approvalAsk(t, p, "one", "42"))
	results := make(chan error, 12)
	var wg sync.WaitGroup
	for range cap(results) {
		wg.Go(func() { results <- p.HandleManagerFrameForSession(t.Context(), "native", answer) })
	}
	wg.Wait()
	close(results)
	var delivered int
	for err := range results {
		if err == nil {
			delivered++
		}
	}
	assert.Equal(t, 1, delivered)
	assert.Equal(t, 1, slot.writeCount())
}

func TestPermissionDeliveryGivenSlotRetiredWhileWaitingForWriterThenSkipOldWrite(t *testing.T) {
	p, _ := approvalPool(t)
	writes := 0
	slot := NewACPSlot(ACPSlotSpec{SlotID: "slot", ProcessEpoch: "one"}, nil)
	slot.proc = &slotWriteProcess{writer: fakeWriteCloser{write: func(data []byte) (int, error) { writes++; return len(data), nil }}}
	slot.phase = ACPSlotPhaseReady
	p.UpsertSlot(slot)
	id := approvalAsk(t, p, "one", "7")
	source := p.router.pendingWorkerReqs[workerRequestKey("native", id)]
	slot.writeMu.Lock()
	done := make(chan error, 1)
	go func() { done <- p.HandleManagerFrameForSession(t.Context(), "native", approvalAnswer(id)) }()
	observed := assert.Eventually(t, func() bool {
		if !source.deliveryMu.TryLock() {
			return true
		}
		source.deliveryMu.Unlock()
		return false
	}, eventuallyWait, eventuallyTick)
	next := newFakeRouterSlot("slot", "two", 0)
	p.UpsertSlot(next)
	slot.writeMu.Unlock()
	require.True(t, observed)
	require.ErrorContains(t, <-done, "worker_retired")
	assert.Zero(t, writes)
	assert.Empty(t, next.writes)
}

func TestPermissionDeliveryGivenWorkerReusesIDDuringWriteThenNewRequestSurvives(t *testing.T) {
	p, _ := approvalPool(t)
	slot := NewACPSlot(ACPSlotSpec{SlotID: "slot", ProcessEpoch: "one"}, nil)
	var next json.RawMessage
	writes := 0
	slot.proc = &slotWriteProcess{writer: fakeWriteCloser{write: func(data []byte) (int, error) {
		writes++
		if writes == 1 {
			next = approvalAsk(t, p, "one", "7")
		}
		return len(data), nil
	}}}
	slot.phase = ACPSlotPhaseReady
	p.UpsertSlot(slot)
	first := approvalAsk(t, p, "one", "7")
	require.NoError(t, p.HandleManagerFrameForSession(t.Context(), "native", approvalAnswer(first)))
	require.NotEqual(t, string(first), string(next))
	require.ErrorContains(t, p.HandleManagerFrameForSession(t.Context(), "native", approvalAnswer(first)), "request_replaced")
	require.NoError(t, p.HandleManagerFrameForSession(t.Context(), "native", approvalAnswer(next)))
	assert.Equal(t, 2, writes)
}

func TestPermissionDeliveryGivenConcurrentCancellationThenNoSecondAnswer(t *testing.T) {
	p, slot := approvalPool(t)
	ctx := withACPTurnID(t.Context(), "turn")
	require.NoError(t, p.HandleManagerFrame(ctx, []byte(`{"jsonrpc":"2.0","method":"session/prompt","params":{"sessionId":"native"},"id":8}`)))
	id := approvalAsk(t, p, "one", "7")
	done := make(chan error, 1)
	go func() { done <- p.router.cancelPendingPermissions(withACPTurnID(ctx, "next"), "native", slot) }()
	err := p.HandleManagerFrameForSession(ctx, "native", approvalAnswer(id))
	if err != nil {
		require.ErrorContains(t, err, "cancelled")
	}
	require.NoError(t, <-done)
	assert.Equal(t, 2, slot.writeCount())
	assert.Empty(t, p.router.pendingWorkerReqs)
}
