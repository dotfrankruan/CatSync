package daemon

import (
	"context"
	"net"
	"net/http"
	"time"
)

// Eviction of keep-alive RPC connections at the MaxConns cap (server.admit).
//
// An RPC connection is evictable when no request is in progress on it:
//
//   - It is idle between requests: net/http reported StateIdle and no
//     request bytes were read after the last response byte was written.
//     The second condition matters because net/http reports StateIdle
//     after it has flushed the response, and its background read may
//     already have read the next request's first bytes by then.
//   - It never carried a request: no request bytes were ever read and it
//     was registered at least rpcNewConnGrace ago. The client pools such
//     connections when a dial finishes after another connection served the
//     request it was started for. The grace keeps a just-dialed connection,
//     whose first request is on its way, from being evicted.
//
// Request bytes make a connection non-evictable as soon as trackedConn.Read
// returns them, before net/http reports StateActive.
//
// Two states become evictable shortly, so admit waits for them (at most
// rpcEvictWait) instead of refusing: a connection whose handler returned
// but whose response net/http is still finishing, and an unused connection
// still inside its grace.
//
// The rules assume a client that does not pipeline requests, which holds
// for net/http's Transport.
const (
	rpcNewConnGrace = 100 * time.Millisecond
	rpcEvictWait    = 250 * time.Millisecond
)

// rpcConnState is the eviction state of one RPC connection. It is guarded
// by trackedConn.rpcMu.
type rpcConnState struct {
	// requested: request bytes were read at least once.
	requested bool
	// readSinceWrite: request bytes were read after the last response
	// write.
	readSinceWrite bool
	// idle: StateIdle was reported with no request bytes read since the
	// last response write, and none have been read since.
	idle bool
	// handlerDone: the handler returned and net/http has not reported the
	// next state yet.
	handlerDone bool
}

type rpcEvictability int

const (
	rpcNotEvictable rpcEvictability = iota
	rpcEvictableSoon
	rpcEvictableNow
)

func (t *trackedConn) noteRequestBytes() {
	if !t.rpc {
		return
	}
	t.rpcMu.Lock()
	t.rpcState.requested = true
	t.rpcState.readSinceWrite = true
	t.rpcState.idle = false
	t.rpcState.handlerDone = false
	t.rpcMu.Unlock()
}

func (t *trackedConn) noteResponseBytes() {
	if !t.rpc {
		return
	}
	t.rpcMu.Lock()
	t.rpcState.readSinceWrite = false
	t.rpcMu.Unlock()
}

// noteHandlerDone runs when the RPC handler returns. net/http then flushes
// the rest of the response and reports StateIdle.
func (t *trackedConn) noteHandlerDone() {
	t.rpcMu.Lock()
	t.rpcState.handlerDone = true
	t.rpcMu.Unlock()
}

// setHTTPState applies an http.Server ConnState transition.
func (t *trackedConn) setHTTPState(state http.ConnState) {
	t.rpcMu.Lock()
	switch state {
	case http.StateNew:
	case http.StateIdle:
		t.rpcState.idle = !t.rpcState.readSinceWrite
		t.rpcState.handlerDone = false
	default:
		t.rpcState.idle = false
		t.rpcState.handlerDone = false
	}
	t.rpcMu.Unlock()
	t.srv.notifyConnChanged()
}

// rpcEvictability reports whether admit may evict t now, soon, or not at
// all. For an unused connection inside its grace, at is when the grace
// ends; otherwise at is zero.
func (t *trackedConn) rpcEvictability(now time.Time) (e rpcEvictability, at time.Time) {
	if !t.rpc {
		return rpcNotEvictable, time.Time{}
	}
	t.rpcMu.Lock()
	defer t.rpcMu.Unlock()
	st := t.rpcState
	switch {
	case st.idle:
		return rpcEvictableNow, time.Time{}
	case !st.requested:
		if end := t.created.Add(rpcNewConnGrace); now.Before(end) {
			return rpcEvictableSoon, end
		}
		return rpcEvictableNow, time.Time{}
	case st.handlerDone:
		// noteRequestBytes clears handlerDone, so no new request has
		// arrived on this connection.
		return rpcEvictableSoon, time.Time{}
	}
	return rpcNotEvictable, time.Time{}
}

// rpcEvictionCandidateLocked returns the least recently active evictable
// RPC connection. If there is none, soon reports whether one may become
// evictable, and wakeAt is the earliest known time that happens (zero
// when only a state change can tell). s.mu must be held.
func (s *server) rpcEvictionCandidateLocked(now time.Time) (victim *trackedConn, soon bool, wakeAt time.Time) {
	for c := range s.conns {
		e, at := c.rpcEvictability(now)
		switch e {
		case rpcEvictableNow:
			if victim == nil || c.lastActive.Load() < victim.lastActive.Load() {
				victim = c
			}
		case rpcEvictableSoon:
			soon = true
			if !at.IsZero() && (wakeAt.IsZero() || at.Before(wakeAt)) {
				wakeAt = at
			}
		}
	}
	if victim != nil {
		return victim, false, time.Time{}
	}
	return nil, soon, wakeAt
}

// connChangedLocked returns a channel that closes at the next connection
// change. s.mu must be held.
func (s *server) connChangedLocked() <-chan struct{} {
	if s.connChanged == nil {
		s.connChanged = make(chan struct{})
	}
	return s.connChanged
}

func (s *server) notifyConnChanged() {
	s.mu.Lock()
	s.notifyConnChangedLocked()
	s.mu.Unlock()
}

func (s *server) notifyConnChangedLocked() {
	if s.connChanged != nil {
		close(s.connChanged)
		s.connChanged = nil
	}
}

// waitConnChange blocks until changed closes, until is reached, or the
// server stops.
func (s *server) waitConnChange(changed <-chan struct{}, until time.Time) {
	timer := time.NewTimer(time.Until(until))
	defer timer.Stop()
	var done <-chan struct{}
	if s.ctx != nil {
		done = s.ctx.Done()
	}
	select {
	case <-changed:
	case <-timer.C:
	case <-done:
	}
}

// trackRPCConnState is the http.Server ConnState hook for RPC connections.
func trackRPCConnState(c net.Conn, state http.ConnState) {
	if tc, ok := c.(*trackedConn); ok && tc.rpc {
		tc.setHTTPState(state)
	}
}

// rpcConnKey carries the RPC connection in request contexts, so the
// handler wrapper (httpHandler) can mark when a handler returns.
type rpcConnKey struct{}

// rpcConnContext is the http.Server ConnContext hook.
func rpcConnContext(ctx context.Context, c net.Conn) context.Context {
	if tc, ok := c.(*trackedConn); ok && tc.rpc {
		return context.WithValue(ctx, rpcConnKey{}, tc)
	}
	return ctx
}
