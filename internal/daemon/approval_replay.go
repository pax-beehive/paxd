package daemon

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"log"
	"strings"

	"github.com/pax-beehive/paxkit/reliablemq"
	"github.com/pax-beehive/paxkit/reliablemq/sqlstore"
)

const missingWorkerReply = "worker_request_missing: no pending worker request for response"

// approvalReplayStore is a read-only view of old ACP replies. The underlying
// SQLite store remains authoritative for receipts, checkpoints and diagnostics.
type approvalReplayStore struct {
	*sqlstore.Store
	orphans map[string]map[int64][sha256.Size]byte
}

// Take this snapshot before starting any workers. A pending JSON-RPC request
// belongs to one worker process and cannot survive a daemon restart. In
// particular, never give an old grant to a new worker reusing the same ID.
func newApprovalReplayStore(db *sql.DB, journal *sqlstore.Store) (*approvalReplayStore, error) {
	// Scan the small queue table first, then seek into the journal replay
	// index. Only legacy failures strictly behind both cursors are eligible.
	rows, err := db.Query(`
        SELECT q.queue_id, j.seq, j.payload_json, j.metadata_json
        FROM transport_queue_state q
        CROSS JOIN transport_journal j ON j.queue_id=q.queue_id AND j.stream=q.stream
        WHERE q.stream='acp' AND q.inbound_applied_through<=q.inbound_acked_through
          AND j.seq>0 AND j.seq<q.inbound_applied_through
          AND j.direction='inbound' AND j.status='received' AND j.kind='data'
          AND j.error_message=?`, missingWorkerReply)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	store := &approvalReplayStore{Store: journal, orphans: make(map[string]map[int64][sha256.Size]byte)}
	for rows.Next() {
		var queue string
		var seq int64
		var payload, metadata []byte
		if err := rows.Scan(&queue, &seq, &payload, &metadata); err != nil {
			return nil, err
		}
		var meta reliablemq.Metadata
		if json.Unmarshal(metadata, &meta) != nil || !isLegacyApprovalReply(queue, meta, payload) {
			continue
		}
		if store.orphans[queue] == nil {
			store.orphans[queue] = make(map[int64][sha256.Size]byte)
		}
		store.orphans[queue][seq] = sha256.Sum256(payload)
		log.Printf("[paxd] excluding prior-worker approval reply from replay queue_id=%q seq=%d reason=worker_request_missing; journal preserved", queue, seq)
	}
	return store, rows.Err()
}

func isLegacyApprovalReply(queue string, meta reliablemq.Metadata, payload []byte) bool {
	if meta["agent_id"] == "" || !strings.HasPrefix(queue, meta["agent_id"]+":") ||
		meta["native_session_id"] == "" || meta["manager_session_id"] == "" || meta["turn_id"] == "" {
		return false
	}
	var reply struct {
		JSONRPC string `json:"jsonrpc"`
		ID      *int64 `json:"id"`
		Result  struct {
			Outcome struct {
				Outcome  string `json:"outcome"`
				OptionID string `json:"optionId"`
			} `json:"outcome"`
		} `json:"result"`
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if !json.Valid(payload) || decoder.Decode(&reply) != nil {
		return false
	}
	choice := reply.Result.Outcome
	return reply.JSONRPC == "2.0" && reply.ID != nil && *reply.ID >= 0 &&
		choice.Outcome == "selected" && (choice.OptionID == "allow" || choice.OptionID == "allow-once")
}

func (s *approvalReplayStore) ListInboundReplay(ctx context.Context, queue string, stream reliablemq.Stream, limit int) ([]reliablemq.Frame, error) {
	orphans := s.orphans[queue]
	if stream != reliablemq.StreamACP || len(orphans) == 0 {
		return s.Store.ListInboundReplay(ctx, queue, stream, limit)
	}
	if limit <= 0 {
		limit = 100
	}
	// Ask for a full page beyond the excluded prefix, so an entire page of
	// orphaned replies cannot hide a real conflict or an unapplied request.
	frames, err := s.Store.ListInboundReplay(ctx, queue, stream, limit+len(orphans))
	if err != nil {
		return nil, err
	}
	visible := frames[:0]
	for _, frame := range frames {
		if digest, ok := orphans[frame.Key.Seq]; ok && frame.Kind == reliablemq.FrameKindData &&
			frame.ErrorMessage == missingWorkerReply && digest == sha256.Sum256(frame.Payload) &&
			isLegacyApprovalReply(queue, frame.Metadata, frame.Payload) {
			continue
		}
		visible = append(visible, frame)
		if len(visible) == limit {
			break
		}
	}
	return visible, nil
}
