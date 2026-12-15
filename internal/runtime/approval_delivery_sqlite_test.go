package runtime

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/pax-beehive/paxkit/reliablemq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestApprovalDeliverySQLite(t *testing.T) {
	const prompt = `{"jsonrpc":"2.0","id":12,"method":"session/prompt","params":{"sessionId":"manager","prompt":[]}}`
	for _, scenario := range []string{
		"same and new sequence duplicates", "failed worker write", "failed applied commit",
		"cancelled request", "replaced worker", "daemon restart",
	} {
		t.Run(scenario, func(t *testing.T) {
			// Given a real journal and a worker request routed through the production pool.
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			spec := validAgentSpec()
			path := filepath.Join(t.TempDir(), "transport.db")
			fixture := newSQLiteReplaySession(t, path, io.Discard)
			bindings := newFakeACPSessionBindingStore()
			require.NoError(t, bindings.BindSessionIDs(ctx, spec.ConnectionID, "manager", "native"))
			routes := newFakeACPRouteStore(spec.ConnectionID)
			newRegistry := func() *ACPPoolRegistry {
				return NewACPPoolRegistry(ACPRouteStoreFactoryFunc(func(string) ACPRouteStore { return routes }))
			}
			registry := newRegistry()
			pool, err := registry.Get(spec.ConnectionID)
			require.NoError(t, err)
			attach := func(epoch string) *approvalTarget {
				routes.seedRoute(ACPRoute{
					ConnectionID: spec.ConnectionID, NativeSessionID: "native", BoundSlotID: "slot",
					BoundProcessEpoch: epoch, Version: 1, ResumeParams: []byte(`{"cwd":"/work"}`),
				})
				worker := &approvalTarget{fakeRouterSlot: newFakeRouterSlot("slot", epoch, 0)}
				pool.UpsertSlot(worker)
				return worker
			}
			slot := attach("one")
			if scenario == "cancelled request" {
				const active = `{"jsonrpc":"2.0","id":10,"method":"session/prompt","params":{"sessionId":"native","prompt":[]}}`
				require.NoError(t, pool.HandleManagerFrameForSession(withACPTurnID(ctx, "turn"), "native", []byte(active)))
			}
			wireID := approvalAsk(t, pool, "one", "539")
			var token string
			require.NoError(t, json.Unmarshal(wireID, &token))
			require.NotEmpty(t, token)
			require.NotEqual(t, "539", token)
			answer := approvalAnswer(wireID)
			frame := func(seq int64, payload []byte) fakeWSMessage {
				t.Helper()
				turnID := "turn"
				if string(payload) == prompt {
					turnID = "next-turn"
				}
				data, err := reliablemq.MarshalEnvelope(reliablemq.Envelope{
					Type: reliablemq.EnvelopeTypeData, QueueID: spec.TransportQueueID, Stream: reliablemq.StreamACP,
					Seq: seq, Payload: payload, Metadata: reliablemq.Metadata{
						"native_session_id": "native", "manager_session_id": "manager", "turn_id": turnID,
					},
				})
				require.NoError(t, err)
				return fakeWSMessage{messageType: websocketTextMessage, payload: data}
			}
			run := func(wantExit string, frames ...fakeWSMessage) {
				t.Helper()
				conn := newFakeWebSocketConn()
				conn.readErrWhenDrained = io.EOF
				enqueueAlignedReconcile(t, conn, spec.TransportQueueID, 0)
				for _, msg := range frames {
					conn.readCh <- msg
				}
				session := NewAgentTunnelSession(spec, AgentTunnelSessionDeps{
					Headers: fakeHeaderProvider{header: http.Header{}}, Dialer: &fakeDialer{conn: conn},
					ACPPoolRegistry: registry, ACPSessionBindings: bindings,
					ReliableEngineFactory: fixture.session.deps.ReliableEngineFactory,
					ApprovalJournal:       fixture.journal,
					Heartbeat:             HeartbeatConfig{PingInterval: time.Hour, ReadTimeout: time.Hour},
				})
				exit := session.Run(ctx)
				require.Equal(t, ExitTransient, exit.Class, exit.Message)
				require.Contains(t, exit.Message, wantExit)
				require.Empty(t, conn.readCh)
			}
			checkpoint := func(applied, received int64) {
				t.Helper()
				state, err := fixture.journal.LoadQueueState(ctx, spec.TransportQueueID, reliablemq.StreamACP)
				require.NoError(t, err)
				assert.Equal(t, received, state.InboundAckedThrough)
				assert.Equal(t, applied, state.InboundAppliedThrough)
			}

			// When the same reply is retried, overtaken by cancellation, or arrives after replacement.
			incoming := []fakeWSMessage{frame(1, answer)}
			next, skipped := int64(2), int64(0)
			want := string(approvalAnswer(json.RawMessage("539")))
			const cancelled = `{"jsonrpc":"2.0","id":539,"result":{"outcome":{"outcome":"cancelled"}}}`
			wantWrites := 2
			if scenario == "failed worker write" || scenario == "daemon restart" {
				slot.fail = errors.New("simulated pre-write failure")
				run(slot.fail.Error(), incoming...)
				checkpoint(0, 1)
				assert.Empty(t, slot.writes)
				require.Len(t, pool.router.pendingWorkerReqs, 1)
				slot.fail = nil
				incoming = nil // Recovery must replay the received row without a network resend.
			}
			switch scenario {
			case "same and new sequence duplicates":
				incoming = append(incoming, frame(1, answer), frame(2, answer))
				next, skipped = 3, 2
			case "failed applied commit":
				db, err := sql.Open("sqlite3", path+"?_busy_timeout=2000")
				require.NoError(t, err)
				defer db.Close()
				_, err = db.ExecContext(ctx, `CREATE TRIGGER fail_applied BEFORE UPDATE OF status ON transport_journal
					WHEN NEW.direction='inbound' AND NEW.status='applied'
					BEGIN SELECT RAISE(ABORT,'simulated applied write failure'); END`)
				require.NoError(t, err)
				run("simulated applied write failure", incoming...)
				checkpoint(0, 1)
				require.Len(t, slot.writes, 1)
				_, err = db.ExecContext(ctx, "DROP TRIGGER fail_applied")
				require.NoError(t, err)
				incoming = nil
				skipped = 1
			case "cancelled request":
				const stop = `{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"manager"}}`
				run("EOF", frame(1, []byte(stop)))
				require.Len(t, slot.writes, 3)
				assert.JSONEq(t, cancelled, string(slot.writes[2]))
				require.NoError(t, pool.HandleSlotFrame(ctx, "slot", "one", []byte(`{"jsonrpc":"2.0","id":10,"result":{"stopReason":"cancelled"}}`)))
				incoming = []fakeWSMessage{frame(2, answer)}
				next, skipped = 3, 2
				want, wantWrites = cancelled, 4
			case "replaced worker", "daemon restart":
				old := slot
				if scenario == "daemon restart" {
					fixture.close()
					fixture = newSQLiteReplaySession(t, path, io.Discard)
					registry = newRegistry()
					pool, err = registry.Get(spec.ConnectionID)
					require.NoError(t, err)
				} else {
					pool.RemoveSlot(ctx, "slot", "one")
				}
				slot = attach("two")
				freshID := approvalAsk(t, pool, "two", "539")
				require.NotEqual(t, string(wireID), string(freshID))
				incoming = append(incoming, frame(2, []byte(`{"jsonrpc":"2.0","id":`+string(freshID)+`,"result":{"outcome":{"outcome":"cancelled"}}}`)))
				want = cancelled
				next, skipped = 3, 1
				defer func() { assert.Empty(t, old.writes) }()
			}

			// Then only the live worker response and the next prompt are delivered, in order.
			run("EOF", append(incoming, frame(next, []byte(prompt)))...)
			checkpoint(next, next)
			assert.Empty(t, pool.router.pendingWorkerReqs)
			latest, found, err := fixture.journal.Get(ctx, replayFrameKey(next))
			require.NoError(t, err)
			require.True(t, found)
			assert.NotContains(t, latest.Metadata, "paxd_approval_disposition")
			assert.NotContains(t, latest.Metadata, "paxd_approval_first_failure")
			if scenario == "failed worker write" || scenario == "daemon restart" {
				first, found, err := fixture.journal.Get(ctx, replayFrameKey(1))
				require.NoError(t, err)
				require.True(t, found)
				assert.Equal(t, "worker_write_failed", first.Metadata["paxd_approval_first_failure"])
			}
			if skipped != 0 {
				row, found, err := fixture.journal.Get(ctx, replayFrameKey(skipped))
				require.NoError(t, err)
				require.True(t, found)
				assert.Equal(t, reliablemq.StatusApplied, row.Status)
				expected := map[string]string{
					"same and new sequence duplicates": "already_forwarded",
					"failed applied commit":            "already_forwarded",
					"cancelled request":                "cancelled",
					"replaced worker":                  "worker_retired",
					"daemon restart":                   "no_live_request",
				}
				assert.Equal(t, expected[scenario], row.Metadata["paxd_approval_disposition"])
				assert.JSONEq(t, string(answer), string(row.Payload))
			}
			require.Len(t, slot.writes, wantWrites)
			assert.JSONEq(t, want, string(slot.writes[wantWrites-2]))
			assert.JSONEq(t, `{"jsonrpc":"2.0","id":12,"method":"session/prompt","params":{"sessionId":"native","prompt":[]}}`, string(slot.writes[wantWrites-1]))
		})
	}
}
