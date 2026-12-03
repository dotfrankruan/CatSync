package daemon

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/daemon/protocol"
)

// rawListener runs serve for every accepted TCP connection.
func rawListener(t *testing.T, serve func(net.Conn)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go serve(c)
		}
	}()
	return ln.Addr().String()
}

// Each data-dial failure gets the code and reason of what actually
// happened. Only trust failures are TLS_PEER_MISMATCH; a connection the
// server dropped before the handshake (what catsyncd does at MaxConns), a
// cancellation, or a timeout is not.
func TestDialTLSClassifiesFailures(t *testing.T) {
	server, client := mustPair(t, roleServer), mustPair(t, roleClient)
	otherServer := mustPair(t, roleServer)
	good := func() *tls.Config { return clientTLSConfig(client, server.cert, []string{protocol.ALPNHTTP}) }

	dropBeforeHandshake := rawListener(t, func(c net.Conn) { _ = c.Close() })
	silent := rawListener(t, func(c net.Conn) {
		time.Sleep(5 * time.Second)
		_ = c.Close()
	})
	notTLS := rawListener(t, func(c net.Conn) {
		_, _ = c.Write([]byte("HTTP/1.1 400 Bad Request\r\n\r\n"))
		time.Sleep(time.Second)
		_ = c.Close()
	})
	pinned := newTLSTestServer(t, serverTLSConfig(server, client.cert, []string{protocol.ALPNHTTP}))
	impostor := newTLSTestServer(t, serverTLSConfig(otherServer, client.cert, []string{protocol.ALPNHTTP}))
	wrongALPN := newTLSTestServer(t, serverTLSConfig(server, client.cert, []string{"other"}))

	cases := []struct {
		name    string
		addr    string
		cfg     func() *tls.Config
		ctx     func() (context.Context, context.CancelFunc)
		code    string
		reason  string
		message string
	}{
		{name: "dropped before handshake", addr: dropBeforeHandshake, cfg: good,
			code: protocol.CodeControlChannelLost, reason: dialReasonPeerClosed, message: "--max-conns"},
		{name: "cancelled", addr: silent, cfg: good,
			ctx: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				time.AfterFunc(100*time.Millisecond, cancel)
				return ctx, cancel
			},
			code: protocol.CodeControlChannelLost, reason: dialReasonCancelled},
		{name: "deadline", addr: silent, cfg: good,
			ctx: func() (context.Context, context.CancelFunc) {
				return context.WithTimeout(context.Background(), 100*time.Millisecond)
			},
			code: protocol.CodeControlChannelLost, reason: dialReasonTimeout},
		{name: "not TLS", addr: notTLS, cfg: good, code: protocol.CodeTLSPeerMismatch, reason: dialReasonHandshake},
		{name: "server certificate not the pinned one", addr: impostor.addr(), cfg: good,
			code: protocol.CodeTLSPeerMismatch, reason: dialReasonCertRejected},
		{name: "pin callback rejects", addr: pinned.addr(),
			cfg: func() *tls.Config {
				cfg := good()
				cfg.VerifyConnection = verifyPinCallback(pinOf(otherServer.der), protocol.CodeTLSPeerMismatch)
				return cfg
			},
			code: protocol.CodeTLSPeerMismatch, reason: dialReasonPinMismatch, message: "pin does not match"},
		{name: "server rejects ALPN", addr: wrongALPN.addr(), cfg: good,
			code: protocol.CodeTLSPeerMismatch, reason: dialReasonTLSRejected},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if tc.ctx != nil {
				ctx, cancel = tc.ctx()
			}
			defer cancel()
			conn, err := dialTLS(ctx, tc.addr, tc.cfg(), protocol.ALPNHTTP)
			if err == nil {
				_ = conn.Close()
				t.Fatal("dial succeeded")
			}
			var pe *protocol.Error
			if !errors.As(err, &pe) || pe.Code != tc.code {
				t.Fatalf("error = %v, want code %s", err, tc.code)
			}
			if code, reason := dialFailureClass(err); code != tc.code || reason != tc.reason {
				t.Errorf("class = %s/%s, want %s/%s (%v)", code, reason, tc.code, tc.reason, err)
			}
			if tc.message != "" && !bytes.Contains([]byte(err.Error()), []byte(tc.message)) {
				t.Errorf("error %q does not mention %q", err, tc.message)
			}
		})
	}

	refused := func() string {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := ln.Addr().String()
		_ = ln.Close()
		return addr
	}()
	_, err := dialTLS(context.Background(), refused, good(), protocol.ALPNHTTP)
	if code, reason := dialFailureClass(err); code != protocol.CodeControlChannelLost || reason != dialReasonConnect {
		t.Errorf("refused connect class = %s/%s", code, reason)
	}
}

// After Close begins, late dial failures are expected and are recorded as
// client_closing, except a real pin mismatch.
func TestTimingDialErrDuringClose(t *testing.T) {
	var buf bytes.Buffer
	c := &Client{timing: &timingRecorder{enc: json.NewEncoder(&buf)}}
	peerClosed := &dataDialError{pe: protocol.NewError(protocol.CodeControlChannelLost, "x"), reason: dialReasonPeerClosed}
	pin := &dataDialError{pe: protocol.NewError(protocol.CodeTLSPeerMismatch, "x"), reason: dialReasonPinMismatch}
	if got := c.timingDialErr(peerClosed); got != error(peerClosed) {
		t.Errorf("before Close: %v relabelled", got)
	}
	c.closing.Store(true)
	c.timing.dataDial("tcp", dialChannelHTTP, time.Millisecond, false, c.timingDialErr(peerClosed))
	c.timing.dataDial("tcp", dialChannelHTTP, time.Millisecond, false, c.timingDialErr(context.Canceled))
	c.timing.dataDial("tcp", dialChannelHTTP, time.Millisecond, false, c.timingDialErr(pin))
	ev := decodeTimingEvents(t, buf.Bytes())
	if len(ev) != 3 {
		t.Fatalf("events = %d", len(ev))
	}
	if ev[0].Error != protocol.CodeControlChannelLost || ev[0].Reason != dialReasonClientClosing {
		t.Errorf("peer closed during Close = %s/%s", ev[0].Error, ev[0].Reason)
	}
	if ev[1].Error != protocol.CodeControlChannelLost || ev[1].Reason != dialReasonClientClosing {
		t.Errorf("cancelled during Close = %s/%s", ev[1].Error, ev[1].Reason)
	}
	if ev[2].Error != protocol.CodeTLSPeerMismatch || ev[2].Reason != dialReasonPinMismatch {
		t.Errorf("pin mismatch during Close = %s/%s", ev[2].Error, ev[2].Reason)
	}
}

// admit evicts the least recently active idle RPC connection at the cap,
// never an active RPC, SFTP, or exec connection.
func TestAdmitEvictsOnlyIdleRPCConnections(t *testing.T) {
	s := &server{
		cfg:        ServerConfig{Limits: protocol.Limits{MaxConns: 3}},
		conns:      map[*trackedConn]struct{}{},
		pending:    map[net.Conn]struct{}{},
		pendingSem: make(chan struct{}, 8),
	}
	add := func(rpc bool, last int64) *trackedConn {
		tc := &trackedConn{Conn: nopConn{}, srv: s, rpc: rpc, created: time.Now()}
		if rpc {
			idleAfterOneRequest(tc)
		}
		tc.lastActive.Store(last)
		s.conns[tc] = struct{}{}
		return tc
	}
	data := add(false, 1)    // SFTP/exec
	newer := add(true, 300)  // idle RPC, recently used
	oldest := add(true, 200) // idle RPC, least recently used
	if !s.admit(nopConn{}) {
		t.Fatal("admit refused although an idle RPC connection could be evicted")
	}
	if _, ok := s.conns[oldest]; ok {
		t.Error("the least recently used idle RPC connection was not evicted")
	}
	if _, ok := s.conns[newer]; !ok {
		t.Error("a more recent idle RPC connection was evicted first")
	}
	if s.counters.rpcIdleEvicted.Load() != 1 {
		t.Errorf("evictions = %d", s.counters.rpcIdleEvicted.Load())
	}
	// Now: data, newer, one pending. Request bytes arrive on newer:
	// nothing is evictable.
	newer.noteRequestBytes()
	if s.admit(nopConn{}) {
		t.Fatal("admit evicted a connection that is not an idle RPC connection")
	}
	if _, ok := s.conns[data]; !ok {
		t.Error("a data connection was evicted")
	}
	if len(s.pendingSem) != 1 {
		t.Errorf("pending slots held = %d, want 1 (a refusal must release its slot)", len(s.pendingSem))
	}
}

// idleAfterOneRequest drives tc through one request and response to
// StateIdle, the way net/http does.
func idleAfterOneRequest(tc *trackedConn) {
	tc.setHTTPState(http.StateNew)
	tc.noteRequestBytes()
	tc.setHTTPState(http.StateActive)
	tc.noteHandlerDone()
	tc.noteResponseBytes()
	tc.setHTTPState(http.StateIdle)
}

func evictability(tc *trackedConn) rpcEvictability {
	e, _ := tc.rpcEvictability(time.Now())
	return e
}

// Reading request bytes makes the connection non-evictable at once, before
// net/http reports StateActive, so a connection carrying a request is not
// evicted.
func TestTrackedConnReadClearsRPCIdle(t *testing.T) {
	s := &server{conns: map[*trackedConn]struct{}{}}
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	tc := newTrackedRPCConn(a, s)
	idleAfterOneRequest(tc)
	if e := evictability(tc); e != rpcEvictableNow {
		t.Fatalf("idle connection evictability = %d, want now", e)
	}
	go func() { _, _ = b.Write([]byte("P")) }()
	buf := make([]byte, 1)
	if _, err := tc.Read(buf); err != nil {
		t.Fatal(err)
	}
	if e := evictability(tc); e != rpcNotEvictable {
		t.Errorf("evictability after request bytes were read = %d, want not evictable", e)
	}
}

// net/http reports StateIdle after it flushed the response, and its
// background read can have read the next request's first byte by then.
// Such a connection must not be marked evictable.
func TestRequestBytesBeforeStateIdleKeepConnectionNotEvictable(t *testing.T) {
	s := &server{conns: map[*trackedConn]struct{}{}}
	tc := newTrackedRPCConn(nopConn{}, s)
	tc.setHTTPState(http.StateNew)
	tc.noteRequestBytes()
	tc.setHTTPState(http.StateActive)
	tc.noteHandlerDone()
	tc.noteResponseBytes()
	tc.noteRequestBytes() // background read: the next request has begun
	tc.setHTTPState(http.StateIdle)
	if e := evictability(tc); e != rpcNotEvictable {
		t.Errorf("evictability = %d, want not evictable", e)
	}
	// The next response completes it; then it is idle again.
	tc.setHTTPState(http.StateActive)
	tc.noteHandlerDone()
	tc.noteResponseBytes()
	tc.setHTTPState(http.StateIdle)
	if e := evictability(tc); e != rpcEvictableNow {
		t.Errorf("evictability after the next response = %d, want now", e)
	}
}

// An RPC connection that never carried a request (the client pooled it
// unused) is evictable once rpcNewConnGrace has passed, and admit waits
// for the grace instead of refusing.
func TestAdmitEvictsUnusedRPCConnectionAfterGrace(t *testing.T) {
	s := &server{
		cfg:        ServerConfig{Limits: protocol.Limits{MaxConns: 2}},
		conns:      map[*trackedConn]struct{}{},
		pending:    map[net.Conn]struct{}{},
		pendingSem: make(chan struct{}, 8),
	}
	data := newTrackedConn(nopConn{}, s)
	unused := newTrackedRPCConn(nopConn{}, s)
	unused.setHTTPState(http.StateNew)
	if e, at := unused.rpcEvictability(unused.created); e != rpcEvictableSoon || !at.Equal(unused.created.Add(rpcNewConnGrace)) {
		t.Fatalf("fresh unused connection = %d until %v, want soon until created+grace", e, at)
	}
	graceEnd := unused.created.Add(rpcNewConnGrace)
	if !s.admit(nopConn{}) {
		t.Fatal("admit refused although the unused RPC connection becomes evictable within the wait")
	}
	if now := time.Now(); now.Before(graceEnd) {
		t.Errorf("admit evicted the unused connection %v before its grace ended", graceEnd.Sub(now))
	}
	if _, ok := s.conns[unused]; ok {
		t.Error("the unused RPC connection was not evicted")
	}
	if _, ok := s.conns[data]; !ok {
		t.Error("a data connection was evicted")
	}
}

// When the handler has returned but net/http has not reported StateIdle
// yet, admit waits for the transition and then evicts. If the connection
// never becomes idle, admit refuses after at most rpcEvictWait.
func TestAdmitWaitsBoundedForFinishingRPCConnection(t *testing.T) {
	newServer := func() *server {
		return &server{
			cfg:        ServerConfig{Limits: protocol.Limits{MaxConns: 1}},
			conns:      map[*trackedConn]struct{}{},
			pending:    map[net.Conn]struct{}{},
			pendingSem: make(chan struct{}, 8),
		}
	}
	finishing := func(s *server) *trackedConn {
		tc := newTrackedRPCConn(nopConn{}, s)
		tc.setHTTPState(http.StateNew)
		tc.noteRequestBytes()
		tc.setHTTPState(http.StateActive)
		tc.noteHandlerDone()
		return tc
	}

	s := newServer()
	tc := finishing(s)
	if e := evictability(tc); e != rpcEvictableSoon {
		t.Fatalf("finishing connection evictability = %d, want soon", e)
	}
	go func() {
		time.Sleep(20 * time.Millisecond)
		tc.noteResponseBytes()
		tc.setHTTPState(http.StateIdle)
	}()
	if !s.admit(nopConn{}) {
		t.Fatal("admit refused although the finishing RPC connection became idle")
	}
	if _, ok := s.conns[tc]; ok {
		t.Error("the RPC connection was not evicted after it became idle")
	}

	s = newServer()
	tc = finishing(s)
	start := time.Now()
	if s.admit(nopConn{}) {
		t.Fatal("admit evicted a connection that never became idle")
	}
	if waited := time.Since(start); waited < rpcEvictWait || waited > rpcEvictWait+2*time.Second {
		t.Errorf("admit refused after %v, want about %v", waited, rpcEvictWait)
	}
	if _, ok := s.conns[tc]; !ok {
		t.Error("the finishing RPC connection was evicted")
	}
	if len(s.pendingSem) != 0 {
		t.Errorf("pending slots held = %d, want 0", len(s.pendingSem))
	}
}

// nopConn is an inert net.Conn for registry tests.
type nopConn struct{}

func (nopConn) Read([]byte) (int, error)         { return 0, io.EOF }
func (nopConn) Write(p []byte) (int, error)      { return len(p), nil }
func (nopConn) Close() error                     { return nil }
func (nopConn) LocalAddr() net.Addr              { return nil }
func (nopConn) RemoteAddr() net.Addr             { return nil }
func (nopConn) SetDeadline(time.Time) error      { return nil }
func (nopConn) SetReadDeadline(time.Time) error  { return nil }
func (nopConn) SetWriteDeadline(time.Time) error { return nil }
