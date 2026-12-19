# Tunnel replay and ACP worker recovery

The November 2026 tunnel incident requires changes in paxd, paxkit, and
pax-manager. Updating Manager alone does not update clients' embedded transport
engine or fix their ACP worker lifecycle.

The final shared dependency is `paxkit v0.0.0-20261116222722-f08901d65244`
(`f08901d652447fefd4a0806437b2d606be13dc30`). Both paxd and pax-manager must
consume this revision for paired validation; merging the shared library does
not update either consumer's embedded dependency.

## Failure and recovery behavior

- The production daemon and standalone ACP forwarder wrap SQLite transport
  storage in `ProducerWriteBehindStore`. The wrapper must expose the durable
  inbound cursor so replay stops at a failed frame and preserves sequence order.
- Worker stdout/stderr must be drained while replay writes stdin. Waiting until
  replay finishes can deadlock two full pipes. Every recovery failure must reap
  the started process, and process completion must support multiple waiters.
- A `session/new` request remains pending until its response's native session ID
  is durably bound. Requests from the worker cannot consume that response
  correlation even if their JSON-RPC IDs collide. The pool retains the boundary
  across websocket reconnects while its workers remain alive.
- Inconsistent durable history returns `transport_history_inconsistent` and
  preserves both SQLite databases. It must not reconnect indefinitely, rotate
  the queue, advance cursors, ACK new input, delete rows, or replay old permission
  responses automatically. Operators must inspect delivery state first.

## Permission reply delivery

The daemon ACP pool gives each worker permission request a fresh JSON-RPC
string ID (`paxd.approval.` followed by 128 random bits in hexadecimal).
The runtime snapshot carries that same ID. Manager echoes it in the reply.
The router restores the worker's original numeric or string ID only for the
matching native session, live request and process epoch. This mapping lives
with the pool across tunnel reconnects. A new daemon cannot reuse a previous
worker's grant. A change to the displayed turn alone does not end an
outstanding background request.

The transport receipt cursor tracks durable input. The applied cursor tracks
local consumption. Neither cursor proves that the worker executed an action.
The pool serializes competing replies and cancellation per request and checks
eligibility again at the slot writer. It submits each frame and its newline
together. A zero-byte error leaves the request pending for ordered retry. A
partial frame retires the writer. A possible write is never blindly retried.

For scoped replies, the tunnel records an undeliverable frame's disposition
in the inbound journal metadata before returning success to reliablemq. A
failed metadata write leaves the frame eligible for retry. Inspect the
original payload together with these locally assigned fields.

- `paxd_approval_first_failure=worker_write_failed` preserves a failed handoff
  even when the next attempt succeeds.
- `paxd_approval_disposition` distinguishes `already_forwarded`, `cancelled`,
  `worker_retired`, `request_replaced`, `turn_mismatch`, `session_mismatch`,
  `write_uncertain` and `no_live_request`. An unmatched turn or session
  leaves the intended request available for a correct reply.
- Recent closure reasons live in a bounded cache. After restart or eviction,
  `no_live_request` means the original recipient is unavailable. Its prior
  outcome remains unknown. Worker stdin offers no execution receipt.

This behavior applies to newly issued scoped IDs. Legacy uncorrelated
responses still surface errors during live delivery.

### Legacy replies on daemon startup

Before starting workers, the daemon identifies old ACP permission replies
that belong to a previous worker. A new process could reuse a numeric request
ID, so forwarding an old grant could authorize a different request.

The daemon excludes a reply from replay only if it was already marked
`received` with the exact missing-worker error
(`worker_request_missing: no pending worker request for response`) at startup.
The sequence must be strictly below the applied cursor, and the applied
cursor must be at or below the receipt cursor. The payload must be a numeric-ID
JSON-RPC approval for `allow` or `allow-once` with matching agent metadata and
both session IDs and a turn ID.

The daemon logs each excluded queue and sequence. It checks the payload
again during replay and leaves the original rows and cursors intact. Other
conflicts still stop recovery. The standalone ACP forwarder retains its
original checks.

## Regression coverage

The runtime and forwarder tests exercise real SQLite through the production
store factory, a 1,010-frame failed backlog, restart and ordered retry,
out-of-order input, native-binding write failure, request/response ID collision,
websocket reconnect, full worker pipes, child cleanup, and inconsistent history.
The unsafe behaviors were reproduced with the previous shared dependency.

The permission delivery tests cover duplicate sequences, new sequences with
the same reply, worker replacement, cancellation, daemon restart, failure
while recording an applied frame, encrypted commands and partial pipe writes.
Run them locally with `GOWORK=off go test -race ./internal/runtime -run
'Test(PermissionDelivery|ApprovalDeliverySQLite|ACPSlotSend)'`.

The Manager repository additionally has an opt-in test,
`TestActualPaxdReplayAcrossReconnectIntegration`, that runs the actual compiled
daemon with fresh local state and a mock ACP worker. A controllable websocket
proxy disconnects the daemon after the early command catalog and before the
creation result. The test checks canonical command synchronization, a working
prompt after reconnect, and exactly one worker invocation per user request.

Run product checks with `GOWORK=off go test ./...`, targeted runtime/forwarder
race tests, and `GOWORK=off go vet ./...`. Build Linux clients with CGO enabled:
the SQLite driver in a `CGO_ENABLED=0` binary is a nonfunctional stub.

## Known limitation

The pool's worker-output path does not retry a failed output callback. An
`ACPSlotEventFrame` calls `ACPPool.HandleSlotFrame`, which calls the attached
session boundary and transport sender. If binding the native session ID fails
temporarily, or the sender rejects the output before journal acceptance, the
slot event handler logs `route frame failed` and discards that worker event.
There is no durable output record to replay in that case. This predates the
inbound-replay changes and remains a separate output-durability gap.

The binding-failure regression verifies that calling the boundary again with
the same response preserves its manager-session correlation; it does not assert
that the production slot event handler performs that retry. Retaining the
boundary across reconnects likewise preserves responses arriving after a
disconnect, rather than recovering callbacks already rejected before journal
acceptance. Retrying the original manager command could repeat worker side
effects, so this change does not add that fallback.

## Rollout state

Source fixes and paired acceptance tests do not upgrade already installed
clients. Inspect each installation's journal read-only and back up the daemon
and transport databases before an upgrade. Do not repair a cursor by guessing
whether its associated command or permission response was already executed.

The incident audit found five old received permission responses below the
applied cursor and two queues with applied cursors above receipt cursors on the
Mac installation. Those records were not modified or replayed. The Ubuntu
installation and Manager did not have these checkpoint inconsistencies at audit
time. Keep that Mac installation out of automatic rollout until the affected
queues have an explicit recovery decision that preserves their original data.
