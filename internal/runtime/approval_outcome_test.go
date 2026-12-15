package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/pax-beehive/paxd/internal/e2ee"
	"github.com/pax-beehive/paxkit/reliablemq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type approvalAudit struct {
	err   error
	saved reliablemq.Metadata
}

func (j *approvalAudit) UpdateMetadata(_ context.Context, _ reliablemq.FrameKey, m reliablemq.Metadata) error {
	if j.err != nil {
		return j.err
	}
	j.saved = m
	return nil
}

func TestPermissionDeliveryGivenUnknownLegacyOrMalformedResponseThenNeverGuess(t *testing.T) {
	p, slot := approvalPool(t)
	audit := &approvalAudit{}
	s := NewAgentTunnelSession(validAgentSpec(), AgentTunnelSessionDeps{ApprovalJournal: audit})
	live := approvalAsk(t, p, "one", "13")
	for _, answer := range [][]byte{
		approvalAnswer(json.RawMessage("13")),
		approvalAnswer(json.RawMessage(`"paxd.approval.notatoken"`)),
		approvalAnswer(json.RawMessage(`"paxd.approval.zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"`)),
		[]byte(fmt.Sprintf(`{"jsonrpc":"2.0","id":%s}`, live)),
		[]byte(fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"result":{},"error":{"code":-1,"message":"fail"}}`, live)),
	} {
		require.Error(t, s.deliverPoolFrame(t.Context(), p, reliablemq.Frame{}, "native", answer))
	}
	assert.Empty(t, audit.saved)
	assert.Empty(t, slot.writes)
	require.Len(t, p.router.pendingWorkerReqs, 1)
	require.NoError(t, p.HandleManagerFrameForSession(t.Context(), "native", approvalAnswer(live)))
}

func TestPermissionDeliveryGivenUncertainWriteThenJournalOutcomeBeforeConsuming(t *testing.T) {
	p, slot := approvalPool(t)
	answer := approvalAnswer(approvalAsk(t, p, "one", "11"))
	slot.fail = fmt.Errorf("partial: %w", errACPWriteUncertain)
	audit := &approvalAudit{err: errors.New("disk busy")}
	s := NewAgentTunnelSession(validAgentSpec(), AgentTunnelSessionDeps{ApprovalJournal: audit})
	frame := reliablemq.Frame{Key: replayFrameKey(4), Metadata: reliablemq.Metadata{"turn_id": "turn"}}
	require.ErrorIs(t, s.deliverPoolFrame(t.Context(), p, frame, "native", answer), audit.err)
	assert.Empty(t, p.router.pendingWorkerReqs)
	slot.fail = nil
	audit.err = nil
	require.NoError(t, s.deliverPoolFrame(t.Context(), p, frame, "native", answer))
	assert.Equal(t, "write_uncertain", audit.saved["paxd_approval_disposition"])
	assert.Equal(t, "turn", audit.saved["turn_id"])
	assert.NotContains(t, frame.Metadata, "paxd_approval_disposition")
	assert.Empty(t, slot.writes)
	s.deps.ApprovalJournal = nil
	require.Error(t, s.deliverPoolFrame(t.Context(), p, frame, "native", answer))
}

func TestPermissionDeliveryGivenMultipleApprovalsThenKeepBackgroundRequestAfterPromptEnd(t *testing.T) {
	p, slot := approvalPool(t)
	ctx := withACPTurnID(t.Context(), "turn")
	require.NoError(t, p.HandleManagerFrame(ctx, []byte(`{"jsonrpc":"2.0","method":"session/prompt","params":{"sessionId":"native"},"id":8}`)))
	one := approvalAsk(t, p, "one", "1")
	two := approvalAsk(t, p, "one", "2")
	require.Error(t, p.HandleSlotFrame(ctx, "slot", "one", []byte(`{"jsonrpc":"2.0","method":"session/request_permission","id":1,"params":{"sessionId":"native"}}`)))
	require.Error(t, p.HandleSlotFrame(ctx, "slot", "old", []byte(`{"jsonrpc":"2.0","method":"session/request_permission","id":3,"params":{"sessionId":"native"}}`)))
	req := approvalAnswer(one)
	require.Error(t, p.HandleManagerFrameForSession(ctx, "", req))
	require.Error(t, p.HandleManagerFrameForSession(withACPTurnID(ctx, "wrong"), "native", req))
	slot.ready = false
	require.Error(t, p.HandleManagerFrameForSession(ctx, "native", req))
	slot.ready = true
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, p.HandleManagerFrameForSession(cancelled, "native", req), context.Canceled)
	require.NoError(t, p.HandleManagerFrameForSession(ctx, "native", req))
	turn := p.RuntimeSnapshot().ActiveTurns[0]
	assert.Equal(t, SessionRuntimeWaitingApproval, turn.RuntimeStatus)
	assert.Equal(t, string(two), string(turn.PendingApprovalID))
	p.AttachOutputSink(ACPRouterOutputSinkFunc(nil))
	require.NoError(t, p.HandleSlotFrame(ctx, "slot", "one", []byte(`{"jsonrpc":"2.0","id":8,"result":{"stopReason":"end_turn"}}`)))
	require.Len(t, p.router.pendingWorkerReqs, 1)
	require.NoError(t, p.HandleManagerFrameForSession(ctx, "native", approvalAnswer(two)))
	assert.Empty(t, p.router.pendingWorkerReqs)
	assert.Equal(t, 3, slot.writeCount())
}

func TestPermissionDeliveryGivenEncryptedResponsesThenCompleteEachCommandOnce(t *testing.T) {
	p, slot := approvalPool(t)
	answer := approvalAnswer(approvalAsk(t, p, "one", "7"))
	receipts := &fakeE2EECommandStore{seen: make(map[string]bool)}
	root := make([]byte, 32)
	bridge := newE2EETransportBridge(root, "agent_1", "queue_1", receipts, func(context.Context, []byte, reliablemq.Metadata) error { return nil })
	audit := &approvalAudit{}
	s := NewAgentTunnelSession(validAgentSpec(), AgentTunnelSessionDeps{ApprovalJournal: audit})
	for _, command := range []string{"first", "second"} {
		enc, err := e2ee.Encrypt(root, e2ee.DirectionCommand, e2ee.Metadata{RecordID: command, AgentID: "agent_1", SessionID: "manager", Kind: "acp_command", KeyEpoch: 1}, answer)
		require.NoError(t, err)
		body, err := json.Marshal(enc)
		require.NoError(t, err)
		f := reliablemq.Frame{Payload: body, Metadata: reliablemq.Metadata{"command_id": command, "connection_epoch": "1"}}
		handled, err := bridge.handleCommand(t.Context(), f, func(ctx context.Context, session string, raw []byte) (string, error) {
			assert.Equal(t, "manager", session)
			return "native", s.deliverPoolFrame(ctx, p, f, "native", raw)
		})
		require.NoError(t, err)
		assert.True(t, handled)
		assert.True(t, receipts.completed[command])
	}
	assert.Empty(t, bridge.pending)
	assert.Equal(t, 1, slot.writeCount())
	assert.Equal(t, "already_forwarded", audit.saved["paxd_approval_disposition"])
}

func TestPermissionDeliveryGivenQueuedPromptThenLateBackgroundApprovalStillReachesWorker(t *testing.T) {
	p, slot := approvalPool(t)
	ctx := t.Context()
	p.AttachOutputSink(ACPRouterOutputSinkFunc(nil))
	prompt := func(id int) {
		req := fmt.Sprintf(`{"jsonrpc":"2.0","method":"session/prompt","params":{"sessionId":"native"},"id":%d}`, id)
		require.NoError(t, p.HandleManagerFrame(withACPTurnID(ctx, fmt.Sprint(id)), []byte(req)))
	}
	prompt(10)
	require.NoError(t, p.HandleSlotFrame(ctx, "slot", "one", []byte(`{"jsonrpc":"2.0","id":10,"result":{"stopReason":"end_turn"}}`)))
	p.router.ensureBackgroundTurn("native", "slot", "one")
	first := approvalAsk(t, p, "one", "7")
	turn := p.RuntimeSnapshot().ActiveTurns[0]
	prompt(11)
	require.NoError(t, p.HandleManagerFrameForSession(withACPTurnID(ctx, turn.TurnID), "native", approvalAnswer(first)))
	assert.Equal(t, 3, slot.writeCount())
	assert.Equal(t, "11", p.RuntimeSnapshot().ActiveTurns[0].TurnID)
}

func TestPermissionDeliveryGivenRetriedWriteThenKeepFirstFailureLabel(t *testing.T) {
	p, slot := approvalPool(t)
	answer := approvalAnswer(approvalAsk(t, p, "one", "9"))
	slot.fail = errors.New("sensitive failure")
	audit := &approvalAudit{}
	s := NewAgentTunnelSession(validAgentSpec(), AgentTunnelSessionDeps{ApprovalJournal: audit})
	frame := reliablemq.Frame{Key: replayFrameKey(1)}
	require.ErrorIs(t, s.deliverPoolFrame(t.Context(), p, frame, "native", answer), slot.fail)
	assert.Equal(t, "worker_write_failed", audit.saved["paxd_approval_first_failure"])
	frame.Metadata = audit.saved
	audit.saved = nil
	require.ErrorIs(t, s.deliverPoolFrame(t.Context(), p, frame, "native", answer), slot.fail)
	assert.Nil(t, audit.saved)
	slot.fail = nil
	require.NoError(t, s.deliverPoolFrame(t.Context(), p, frame, "native", answer))
	assert.Equal(t, 1, slot.writeCount())
}

func TestPermissionDeliveryGivenStaleTurnThenNeverConsumeLiveRequest(t *testing.T) {
	p, slot := approvalPool(t)
	ctx := withACPTurnID(t.Context(), "turn")
	require.NoError(t, p.HandleManagerFrame(ctx, []byte(`{"jsonrpc":"2.0","method":"session/prompt","params":{"sessionId":"native"},"id":8}`)))
	id := approvalAsk(t, p, "one", "42")
	audit := &approvalAudit{}
	s := NewAgentTunnelSession(validAgentSpec(), AgentTunnelSessionDeps{ApprovalJournal: audit})
	require.NoError(t, s.deliverPoolFrame(withACPTurnID(ctx, "unrelated"), p, reliablemq.Frame{}, "native", approvalAnswer(id)))
	assert.Equal(t, "turn_mismatch", audit.saved["paxd_approval_disposition"])
	assert.Len(t, p.router.pendingWorkerReqs, 1)
	assert.Equal(t, 1, slot.writeCount())
	require.NoError(t, p.HandleManagerFrameForSession(ctx, "native", approvalAnswer(id)))
	assert.Equal(t, 2, slot.writeCount())
}

func TestPermissionDeliveryGivenOldTokenAfterEvictionThenRecordNoLiveTarget(t *testing.T) {
	p, slot := approvalPool(t)
	var oldest json.RawMessage
	for i := 0; i <= sessionRuntimeTerminalLimit; i++ {
		id := approvalAsk(t, p, "one", "5")
		if i == 0 {
			oldest = id
		}
		require.NoError(t, p.HandleManagerFrameForSession(t.Context(), "native", approvalAnswer(id)))
	}
	assert.Len(t, p.router.closedApprovals, sessionRuntimeTerminalLimit)
	require.ErrorContains(t, p.HandleManagerFrameForSession(t.Context(), "native", approvalAnswer(oldest)), "no_live_request")
	assert.Equal(t, sessionRuntimeTerminalLimit+1, slot.writeCount())
}
