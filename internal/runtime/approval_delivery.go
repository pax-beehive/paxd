package runtime

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"

	"github.com/pax-beehive/paxkit/reliablemq"
)

// Approval IDs exposed to Manager must never name another permission, even
// after a daemon restart or when a worker reuses a numeric JSON-RPC ID.
const (
	approvalIDPrefix     = "paxd.approval."
	approvalDisposition  = "paxd_approval_disposition"
	approvalFirstFailure = "paxd_approval_first_failure"
)

func newApprovalID() json.RawMessage {
	var nonce [16]byte
	rand.Read(nonce[:])
	return json.RawMessage(`"` + approvalIDPrefix + hex.EncodeToString(nonce[:]) + `"`)
}

func approvalToken(raw json.RawMessage) string {
	var id string
	if json.Unmarshal(raw, &id) != nil {
		return ""
	}
	suffix, ok := strings.CutPrefix(id, approvalIDPrefix)
	if !ok || len(suffix) != 32 {
		return ""
	}
	if _, err := hex.DecodeString(suffix); err != nil {
		return ""
	}
	return id
}

// Keep extension fields and numeric precision intact in both directions.
func replaceRPCID(payload []byte, id json.RawMessage) ([]byte, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil {
		return nil, err
	}
	fields["id"] = id
	return json.Marshal(fields)
}

func (r *ACPRouter) registerWorkerRequest(session, slotID, epoch string, msg acpRPCMessage, payload []byte) ([]byte, error) {
	pending := &pendingWorkerRequest{requestID: msg.ID, slotID: slotID, processEpoch: epoch, nativeSessionID: session}
	permission := isRuntimeApprovalMethod(msg.Method)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.scopeApprovalIDs && !permission && approvalToken(msg.ID) != "" {
		return nil, ACPRouterError{Code: "worker_request_reserved_id", Message: "permission ID namespace is reserved"}
	}
	if permission && r.scopeApprovalIDs {
		if slot := r.slots[slotID]; slot == nil || slot.ProcessEpoch() != epoch {
			return nil, ACPRouterError{Code: "worker_request_source_stale", Message: "permission request from retired worker"}
		}
		// A projection handoff alone does not end a background worker RPC.
		// Retire a prior turn's token only on actual native ID reuse.
		turn, active := r.projector.ActiveTurn(session)
		for key, other := range r.pendingWorkerReqs {
			if other.nativeSessionID != session || other.slotID != slotID ||
				other.processEpoch != epoch || rpcIDKey(other.workerID) != rpcIDKey(msg.ID) {
				continue
			}
			// A worker may issue another request immediately after reading
			// the reply, before Send returns on the writer goroutine.
			if other.writing || (other.runtimeApproval && (!active || turn.TurnID != other.turnID)) {
				r.closeWorkerRequestLocked(key, other, "request_replaced")
				continue
			}
			return nil, ACPRouterError{Code: "worker_request_in_use", Message: "permission request ID is already pending"}
		}
		pending.workerID = msg.ID
		pending.requestID = newApprovalID()
		var err error
		payload, err = replaceRPCID(payload, pending.requestID)
		if err != nil {
			return nil, err
		}
	}
	if permission {
		if turn, active := r.projector.ActiveTurn(session); active && turn.SlotID == slotID && turn.ProcessEpoch == epoch {
			pending.turnID = turn.TurnID
			pending.runtimeApproval = true
			r.projector.WaitForApproval(session, turn.TurnID, pending.requestID)
		}
	}
	r.pendingWorkerReqs[workerRequestKey(session, pending.requestID)] = pending
	return payload, nil
}

// This particular frame cannot be delivered. A live request with another
// turn may still accept its own reply. Never infer that an earlier write succeeded.
type undeliverableApproval struct{ reason string }

func (c *undeliverableApproval) Error() string { return "permission reply disposition: " + c.reason }

func (r *ACPRouter) closeWorkerRequestLocked(key string, pending *pendingWorkerRequest, reason string) {
	if r.pendingWorkerReqs[key] != pending {
		return
	}
	delete(r.pendingWorkerReqs, key)
	if len(pending.workerID) == 0 {
		return
	}
	// The cache is diagnostic only. Eviction cannot make a token live again.
	if r.closedApprovals == nil {
		r.closedApprovals = make(map[string]string)
	}
	r.closedApprovals[key] = reason
	r.closedApprovalKeys = append(r.closedApprovalKeys, key)
	if len(r.closedApprovalKeys) > sessionRuntimeTerminalLimit {
		delete(r.closedApprovals, r.closedApprovalKeys[0])
		r.closedApprovalKeys = r.closedApprovalKeys[1:]
	}
}

func (r *ACPRouter) removeWorkerRequestsLocked(slotID, epoch string) {
	for key, p := range r.pendingWorkerReqs {
		if p.slotID == slotID && (epoch == "" || p.processEpoch == epoch) {
			r.closeWorkerRequestLocked(key, p, "worker_retired")
		}
	}
}

func (r *ACPRouter) missingWorkerRequestLocked(key string, msg acpRPCMessage) error {
	if r.scopeApprovalIDs && approvalToken(msg.ID) != "" {
		// An ID from a prior daemon can never become live in this process.
		// Its original result is unknown, so record the absence of a route.
		reason := r.closedApprovals[key]
		if reason == "" {
			reason = "no_live_request"
			for _, other := range r.pendingWorkerReqs {
				if rpcIDKey(msg.ID) == rpcIDKey(other.requestID) {
					reason = "session_mismatch"
					break
				}
			}
		}
		return &undeliverableApproval{reason: reason}
	}
	return ACPRouterError{Code: "worker_request_missing", Message: "no pending worker request for response"}
}

func (r *ACPRouter) handleManagerResponse(ctx context.Context, session string, msg acpRPCMessage, payload []byte) error {
	if session == "" {
		return ACPRouterError{Code: "session_id_required", Message: "manager response requires native session context"}
	}
	if token := approvalToken(msg.ID); token != "" && r.scopeApprovalIDs {
		if msg.JSONRPC != "2.0" || (len(msg.Result) > 0) == (msg.Error != nil) {
			return ACPRouterError{Code: "invalid_acp_frame", Message: "permission reply requires exactly one result or error"}
		}
		// Match the JSON string value even if the peer used Unicode escapes.
		msg.ID = json.RawMessage(`"` + token + `"`)
	}
	key := workerRequestKey(session, msg.ID)
	r.mu.Lock()
	source := r.pendingWorkerReqs[key]
	r.mu.Unlock()
	// Serialize competing cancellation and replies for this request only. Never
	// hold the router mutex across a potentially blocking worker pipe write.
	if source != nil {
		source.deliveryMu.Lock()
		defer source.deliveryMu.Unlock()
	}
	r.mu.Lock()
	if source == nil || r.pendingWorkerReqs[key] != source {
		err := r.missingWorkerRequestLocked(key, msg)
		r.mu.Unlock()
		return err
	}
	if turn := acpTurnID(ctx); turn != "" && source.turnID != "" && turn != source.turnID {
		r.mu.Unlock()
		if len(source.workerID) != 0 {
			return &undeliverableApproval{reason: "turn_mismatch"}
		}
		return ACPRouterError{Code: "turn_mismatch", Message: "permission response belongs to another turn"}
	}
	slot := r.slots[source.slotID]
	if slot == nil || slot.ProcessEpoch() != source.processEpoch {
		r.closeWorkerRequestLocked(key, source, "worker_retired")
		r.mu.Unlock()
		if len(source.workerID) != 0 {
			return &undeliverableApproval{reason: "worker_retired"}
		}
		return ACPRouterError{Code: "worker_request_source_stale", Message: "worker request source is no longer live"}
	}
	r.mu.Unlock()
	if !slot.Ready() {
		return ACPRouterError{Code: "worker_unavailable", Message: "worker is not ready for response"}
	}
	if len(source.workerID) != 0 {
		var err error
		payload, err = replaceRPCID(payload, source.workerID)
		if err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err := r.writeWorkerResponse(ctx, slot, source, key, msg, payload)
	var closed *undeliverableApproval
	if errors.As(err, &closed) {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	source.writing = false
	if err != nil && !errors.Is(err, errACPWriteUncertain) {
		if len(source.workerID) != 0 {
			return &approvalWriteFailure{err}
		}
		return err
	}
	if r.pendingWorkerReqs[key] == source {
		r.finishWorkerResponseLocked(key, source, msg, err)
	}
	if err != nil && len(source.workerID) != 0 {
		return &undeliverableApproval{reason: "write_uncertain"}
	}
	return err
}

func (r *ACPRouter) writeWorkerResponse(ctx context.Context, slot ACPRouterSlot, source *pendingWorkerRequest, key string, msg acpRPCMessage, payload []byte) error {
	beforeWrite := func() error {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.pendingWorkerReqs[key] != source {
			return r.missingWorkerRequestLocked(key, msg)
		}
		source.writing = true
		return nil
	}
	data := append([]byte(nil), payload...)
	if checked, ok := slot.(interface {
		sendChecked(context.Context, []byte, func() error) error
	}); ok {
		return checked.sendChecked(ctx, data, beforeWrite)
	}
	if err := beforeWrite(); err != nil {
		return err
	}
	return slot.Send(ctx, data)
}

func (r *ACPRouter) finishWorkerResponseLocked(key string, source *pendingWorkerRequest, msg acpRPCMessage, err error) {
	session := source.nativeSessionID
	reason := "already_forwarded"
	var result struct {
		Outcome struct {
			Outcome string `json:"outcome"`
		} `json:"outcome"`
	}
	if json.Unmarshal(msg.Result, &result) == nil && result.Outcome.Outcome == "cancelled" {
		reason = "cancelled"
	}
	if err != nil {
		reason = "write_uncertain"
	}
	r.closeWorkerRequestLocked(key, source, reason)
	if source.runtimeApproval && err == nil {
		r.projector.ResolveApproval(session, source.turnID)
		for _, p := range r.pendingWorkerReqs {
			if p.runtimeApproval && p.nativeSessionID == session && p.turnID == source.turnID {
				r.projector.WaitForApproval(session, p.turnID, p.requestID)
				break
			}
		}
	}
	r.signalSlotDrainIfIdleLocked(source.slotID)
}

type approvalWriteFailure struct{ error }

func (e *approvalWriteFailure) Unwrap() error { return e.error }

// ApprovalJournal annotates the current inbound frame, without changing its payload or progress.
type ApprovalJournal interface {
	UpdateMetadata(ctx context.Context, key reliablemq.FrameKey, metadata reliablemq.Metadata) error
}

// Consume an undeliverable scoped reply only after its disposition is
// durable. The transport applied cursor says nothing about worker execution.
func (s *AgentTunnelSession) deliverPoolFrame(ctx context.Context, pool *ACPPool, frame reliablemq.Frame, native string, payload []byte) error {
	err := pool.HandleManagerFrameForSession(ctx, native, payload)
	if err == nil || s.deps.ApprovalJournal == nil {
		return err
	}

	var closed *undeliverableApproval
	var failed *approvalWriteFailure
	var field, value string
	switch {
	case errors.As(err, &closed):
		field, value = approvalDisposition, closed.reason
	case errors.As(err, &failed):
		// MarkApplied clears the latest transport error. Preserve the first
		// failed handoff without copying payloads or private error text.
		field, value = approvalFirstFailure, "worker_write_failed"
		if frame.Metadata[field] != "" {
			return err
		}
	default:
		return err
	}
	metadata := frame.Metadata.Clone()
	if metadata == nil {
		metadata = reliablemq.Metadata{}
	}
	metadata[field] = value
	if recordErr := s.deps.ApprovalJournal.UpdateMetadata(ctx, frame.Key, metadata); recordErr != nil {
		return errors.Join(err, fmt.Errorf("record permission reply outcome: %w", recordErr))
	}
	if failed != nil {
		return err
	}
	log.Printf("[paxd] permission reply disposition queue_id=%q seq=%d reason=%s", frame.Key.QueueID, frame.Key.Seq, value)
	return nil
}
