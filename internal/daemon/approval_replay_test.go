package daemon

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	"github.com/pax-beehive/paxkit/reliablemq"
	"github.com/pax-beehive/paxkit/reliablemq/sqlstore"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	replayQueue     = "agent_test:connection"
	missingWorker   = "worker_request_missing: no pending worker request for response"
	allowReply      = `{"id":10,"result":{"outcome":{"outcome":"selected","optionId":"allow"}},"jsonrpc":"2.0"}`
	permissionReply = `{"jsonrpc":"2.0","id":12,"result":{"outcome":{"outcome":"selected","optionId":"allow-once"}}}`
)

func openReplayJournal(t *testing.T) (*sql.DB, *sqlstore.Store) {
	t.Helper()
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "transport.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	journal, err := sqlstore.NewSQLite(db, sqlstore.WithTableName("transport_journal"))
	require.NoError(t, err)
	return db, journal
}

func receiveReplayFrame(t *testing.T, journal *sqlstore.Store, seq int64, payload string) reliablemq.FrameKey {
	t.Helper()
	key := reliablemq.FrameKey{QueueID: replayQueue, Stream: reliablemq.StreamACP, Direction: reliablemq.DirectionInbound, Seq: seq}
	inserted, _, err := journal.SaveInboundIfAbsent(t.Context(), reliablemq.Frame{
		Key: key, Kind: reliablemq.FrameKindData, Payload: []byte(payload),
		Metadata: reliablemq.Metadata{"agent_id": "agent_test", "manager_session_id": "manager", "native_session_id": "native", "turn_id": "turn"},
	})
	require.NoError(t, err)
	require.True(t, inserted)
	return key
}

func TestApprovalReplayGivenColdStartThenPreserveOrphansAndDrainEveryPage(t *testing.T) {
	db, journal := openReplayJournal(t)
	ctx := t.Context()
	for i, reply := range []string{allowReply, permissionReply, permissionReply} {
		key := receiveReplayFrame(t, journal, int64(i+1), reply)
		require.NoError(t, journal.RecordDispatchFailure(ctx, key, missingWorker))
	}
	require.NoError(t, journal.MarkApplied(ctx, receiveReplayFrame(t, journal, 4, `{"method":"session/prompt"}`)))
	before, err := journal.ListInboundReplay(ctx, replayQueue, reliablemq.StreamACP, 10)
	require.NoError(t, err)
	require.Len(t, before, 3)
	beforeState, err := journal.LoadQueueState(ctx, replayQueue, reliablemq.StreamACP)
	require.NoError(t, err)
	store, err := newApprovalReplayStore(db, journal)
	require.NoError(t, err)
	wrapped := reliablemq.NewProducerWriteBehindStore(store, reliablemq.WithProducerWriteBehindRequireBatchStore())
	defer wrapped.Close(context.Background())
	var delivered []int64
	engine := reliablemq.NewEngine(reliablemq.Config{}, wrapped, nil, reliablemq.DispatcherFunc(func(_ context.Context, f reliablemq.Frame) error {
		delivered = append(delivered, f.Key.Seq)
		return nil
	}))
	require.NoError(t, engine.ReplayInbound(ctx, replayQueue, reliablemq.StreamACP, 2))
	assert.Empty(t, delivered)
	state, err := journal.LoadQueueState(ctx, replayQueue, reliablemq.StreamACP)
	require.NoError(t, err)
	assert.Equal(t, beforeState, state)
	for seq := int64(5); seq <= 9; seq++ {
		receiveReplayFrame(t, journal, seq, `{"method":"session/prompt"}`)
	}
	require.NoError(t, engine.ReplayInbound(ctx, replayQueue, reliablemq.StreamACP, 2))
	assert.Equal(t, []int64{5, 6, 7, 8, 9}, delivered)
	after, err := journal.ListInboundReplay(ctx, replayQueue, reliablemq.StreamACP, 10)
	require.NoError(t, err)
	assert.Equal(t, before, after)
}

func TestApprovalReplayGivenAnotherConflictThenStopBeforeDispatch(t *testing.T) {
	for _, test := range []struct {
		name    string
		payload string
		message string
		change  string
	}{
		{"request", `{"id":7,"method":"session/prompt","params":{}}`, missingWorker, ""},
		{"request with result", `{"jsonrpc":"2.0","id":12,"method":"session/prompt","result":{"outcome":{"outcome":"selected","optionId":"allow"}}}`, missingWorker, ""},
		{"invalid id", `{"jsonrpc":"2.0","id":null,"result":{"outcome":{"outcome":"selected","optionId":"allow"}}}`, missingWorker, ""},
		{"scoped id", `{"jsonrpc":"2.0","id":"paxd.approval.0123456789abcdef0123456789abcdef","result":{"outcome":{"outcome":"selected","optionId":"allow"}}}`, missingWorker, ""},
		{"missing selection", `{"jsonrpc":"2.0","id":12,"result":{"outcome":{"outcome":"selected"}}}`, missingWorker, ""},
		{"different failure", permissionReply, "worker_request_source_stale", ""},
		{"missing correlation", permissionReply, missingWorker, "UPDATE transport_journal SET metadata_json='{}' WHERE seq=2"},
		{"at applied cursor", permissionReply, missingWorker, "UPDATE transport_queue_state SET inbound_applied_through=2"},
		{"impossible checkpoint", permissionReply, missingWorker, "UPDATE transport_queue_state SET inbound_acked_through=1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			db, journal := openReplayJournal(t)
			ctx := t.Context()
			require.NoError(t, journal.RecordDispatchFailure(ctx, receiveReplayFrame(t, journal, 1, permissionReply), missingWorker))
			require.NoError(t, journal.RecordDispatchFailure(ctx, receiveReplayFrame(t, journal, 2, test.payload), test.message))
			require.NoError(t, journal.MarkApplied(ctx, receiveReplayFrame(t, journal, 3, `{"method":"session/prompt"}`)))
			if test.change != "" {
				_, err := db.Exec(test.change)
				require.NoError(t, err)
			}
			store, err := newApprovalReplayStore(db, journal)
			require.NoError(t, err)
			engine := reliablemq.NewEngine(reliablemq.Config{}, store, nil, reliablemq.DispatcherFunc(func(context.Context, reliablemq.Frame) error {
				return errors.New("unexpected dispatch")
			}))
			require.ErrorIs(t, engine.ReplayInbound(ctx, replayQueue, reliablemq.StreamACP, 1), reliablemq.ErrInboundHistoryInconsistent)
		})
	}
}

func TestApprovalReplayGivenChangedReplyThenKeepItVisible(t *testing.T) {
	db, journal := openReplayJournal(t)
	ctx := t.Context()
	key := receiveReplayFrame(t, journal, 1, permissionReply)
	require.NoError(t, journal.RecordDispatchFailure(ctx, key, missingWorker))
	require.NoError(t, journal.MarkApplied(ctx, receiveReplayFrame(t, journal, 2, `{"method":"session/prompt"}`)))
	store, err := newApprovalReplayStore(db, journal)
	require.NoError(t, err)
	frames, err := store.ListInboundReplay(ctx, replayQueue, reliablemq.StreamACP, 0)
	require.NoError(t, err)
	require.Empty(t, frames)

	_, err = db.Exec("UPDATE transport_journal SET payload_json=? WHERE seq=1", allowReply)
	require.NoError(t, err)
	frames, err = store.ListInboundReplay(ctx, replayQueue, reliablemq.StreamACP, 0)
	require.NoError(t, err)
	require.Len(t, frames, 1)
	assert.Equal(t, key, frames[0].Key)
	assert.JSONEq(t, allowReply, string(frames[0].Payload))
}

func TestApprovalReplayGivenLiveFailureThenRetainStrictRecovery(t *testing.T) {
	db, journal := openReplayJournal(t)
	store, err := newApprovalReplayStore(db, journal)
	require.NoError(t, err)
	ctx := t.Context()
	require.NoError(t, journal.RecordDispatchFailure(ctx, receiveReplayFrame(t, journal, 1, permissionReply), missingWorker))
	require.NoError(t, journal.MarkApplied(ctx, receiveReplayFrame(t, journal, 2, `{"method":"session/prompt"}`)))
	frames, err := store.ListInboundReplay(ctx, replayQueue, reliablemq.StreamACP, 1)
	require.NoError(t, err)
	require.Len(t, frames, 1)
	assert.Equal(t, int64(1), frames[0].Key.Seq)
}
