package daemon

import "net/http"

// Replay policy for TCP control RPCs.
//
// With HTTP keep-alive, the server can close an idle RPC connection while
// the client is sending a request on it: the http.Server idle timeout, the
// --idle-timeout monitor, eviction of idle RPC connections when MaxConns is
// full (server.admit), and DRAINING all do this. net/http retries a request
// on a reused connection in three cases (Transport.shouldRetryRequest, Go
// 1.26):
//
//  1. Nothing was written. Any request with a rewindable body is retried.
//  2. The whole request was written and the connection then closed (EOF) or
//     failed before the first response byte. Retried only for replayable
//     requests.
//  3. Never after the first response byte: a stream cut mid-response is an
//     error, not a retry.
//
// Case 2 means a replayed request may already have run on the server; only
// the response was lost. A route is marked replayable only if running it
// twice in a row, with the same body, leaves the same state and returns an
// equivalent answer. Retries happen on a fresh connection right away, never
// later.
//
// The marker is a zero-length Idempotency-Key header. net/http's
// Request.isReplayable only checks that the key exists, and Header.Write
// skips keys without values, so the header never reaches the wire and the
// protocol is unchanged (TestRPCReplayMarkerNeverOnWire).

// rpcReplayDecision records whether a route may be replayed and why.
type rpcReplayDecision struct {
	replayable bool
	reason     string
}

// rpcReplayPolicy holds one explicit decision per RPC path. A path missing
// here is never replayed (rpcReplayable), and
// TestRPCReplayPolicyCoversEveryRoute fails until it is added.
var rpcReplayPolicy = map[string]rpcReplayDecision{
	"/v1/manifest":  {true, "read-only traversal; streamed, so it can only be replayed before the first record arrives and then starts from the beginning"},
	"/v1/hash":      {true, "read-only hashing; streamed, replayed only before the first record"},
	"/v1/stat":      {true, "read-only lstat"},
	"/v1/samefile":  {true, "read-only inode comparison"},
	"/v1/mkdir":     {true, "MkdirAll of the same paths; a second run finds them present and reports the same count"},
	"/v1/metadata":  {true, "sets an absolute mode and mtime, so a second run writes the same values"},
	"/v1/handoff":   {true, "guarded by detached.CompareAndSwap; a second call answers detached and does not start beginDetach again"},
	"/v1/heartbeat": {true, "only refreshes the detached liveness timestamp; an immediate second refresh changes nothing"},
	"/v1/bye":       {true, "a second bye finds shutdown already queued (non-blocking send) or the listener closed; sendGoodbye ignores its result"},
}

// rpcReplayable reports whether path has an explicit replay-safe decision.
func rpcReplayable(path string) bool {
	return rpcReplayPolicy[path].replayable
}

// markReplayable lets net/http retry req after a stale keep-alive
// connection, but only for paths that rpcReplayPolicy allows. Other paths
// stay non-replayable and fail with CONTROL_CHANNEL_LOST if the race hits.
func markReplayable(req *http.Request, path string) {
	if rpcReplayable(path) {
		req.Header[idempotencyKeyHeader] = nil
	}
}

// idempotencyKeyHeader is the canonical header key net/http checks in
// Request.isReplayable.
const idempotencyKeyHeader = "Idempotency-Key"
