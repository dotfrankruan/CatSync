package daemon

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/daemon/protocol"
)

// tlsTestServer is a minimal pinned TLS listener. Each accepted connection
// completes the handshake, writes one byte (so the client processes the
// post-handshake NewSessionTicket), and closes.
type tlsTestServer struct {
	ln  net.Listener
	cfg *tls.Config

	mu       sync.Mutex
	accepted []tls.ConnectionState
	failed   []error
	verify   []tls.ConnectionState
}

func newTLSTestServer(t testing.TB, cfg *tls.Config) *tlsTestServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &tlsTestServer{ln: ln, cfg: cfg}
	inner := cfg.VerifyConnection
	cfg.VerifyConnection = func(cs tls.ConnectionState) error {
		s.mu.Lock()
		s.verify = append(s.verify, cs)
		s.mu.Unlock()
		if inner == nil {
			return nil
		}
		return inner(cs)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(5 * time.Second))
				tc := tls.Server(c, s.cfg)
				if err := tc.Handshake(); err != nil {
					s.mu.Lock()
					s.failed = append(s.failed, err)
					s.mu.Unlock()
					return
				}
				s.mu.Lock()
				s.accepted = append(s.accepted, tc.ConnectionState())
				s.mu.Unlock()
				_, _ = tc.Write([]byte{1})
				var b [1]byte
				_, _ = tc.Read(b[:]) // wait for the client to close
			}()
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return s
}

func (s *tlsTestServer) addr() string { return s.ln.Addr().String() }

func (s *tlsTestServer) lastVerify() (tls.ConnectionState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.verify) == 0 {
		return tls.ConnectionState{}, false
	}
	return s.verify[len(s.verify)-1], true
}

func (s *tlsTestServer) counts() (accepted, failed int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.accepted), len(s.failed)
}

// resumeDial dials through dialTLS, reads the server's byte so a session
// ticket is processed into the cache, and returns the connection state.
func resumeDial(addr string, cfg *tls.Config) (tls.ConnectionState, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := dialTLS(ctx, addr, cfg, protocol.ALPNHTTP)
	if err != nil {
		return tls.ConnectionState{}, err
	}
	defer conn.Close()
	tc := conn.(*tls.Conn)
	_ = tc.SetReadDeadline(time.Now().Add(5 * time.Second))
	var b [1]byte
	if _, err := tc.Read(b[:]); err != nil {
		return tls.ConnectionState{}, err
	}
	return tc.ConnectionState(), nil
}

// waitCounts waits until the server has recorded want handshakes in total.
func waitCounts(t *testing.T, s *tlsTestServer, want int) (accepted, failed int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		a, f := s.counts()
		if a+f >= want || time.Now().After(deadline) {
			return a, f
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// decodeTimingEvents parses CATSYNC_BENCH_TIMING JSONL.
func decodeTimingEvents(t testing.TB, data []byte) []timingEvent {
	t.Helper()
	var out []timingEvent
	for _, line := range bytes.Split(bytes.TrimSpace(data), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var ev timingEvent
		if err := json.Unmarshal(line, &ev); err != nil {
			t.Fatalf("timing line %q: %v", line, err)
		}
		out = append(out, ev)
	}
	return out
}

func mustPair(t *testing.T, role certRole) *certPair {
	t.Helper()
	p, err := newCertPair(role, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func resumableClient(client, server *certPair, cache tls.ClientSessionCache) *tls.Config {
	cfg := clientTLSConfig(client, server.cert, []string{protocol.ALPNHTTP})
	cfg.ClientSessionCache = cache
	return cfg
}

func TestTLSResumptionKeepsPinsOnBothSides(t *testing.T) {
	server, client := mustPair(t, roleServer), mustPair(t, roleClient)
	srv := newTLSTestServer(t, resumableServerTLSConfig(server, client.cert, []string{protocol.ALPNHTTP}))

	var clientVerify []tls.ConnectionState
	cfg := resumableClient(client, server, newClientSessionCache())
	pin := cfg.VerifyConnection
	cfg.VerifyConnection = func(cs tls.ConnectionState) error {
		clientVerify = append(clientVerify, cs)
		return pin(cs)
	}

	first, err := resumeDial(srv.addr(), cfg)
	if err != nil {
		t.Fatalf("first dial: %v", err)
	}
	if first.DidResume {
		t.Fatal("first connection claims to have resumed")
	}
	second, err := resumeDial(srv.addr(), cfg)
	if err != nil {
		t.Fatalf("second dial: %v", err)
	}
	if !second.DidResume {
		t.Fatal("second connection did not resume")
	}
	if len(clientVerify) != 2 || !clientVerify[1].DidResume {
		t.Fatalf("client VerifyConnection calls = %d (resumed=%v), want it to run on the resumed handshake",
			len(clientVerify), len(clientVerify) == 2 && clientVerify[1].DidResume)
	}
	if !bytes.Equal(clientVerify[1].PeerCertificates[0].Raw, server.der) {
		t.Error("resumed client VerifyConnection did not see the pinned server leaf")
	}
	waitCounts(t, srv, 2)
	sv, ok := srv.lastVerify()
	if !ok || !sv.DidResume {
		t.Fatal("server VerifyConnection did not run on the resumed handshake")
	}
	if len(sv.PeerCertificates) == 0 || !bytes.Equal(sv.PeerCertificates[0].Raw, client.der) {
		t.Error("resumed server VerifyConnection did not see the original pinned client leaf")
	}
}

// A resumed handshake must still be rejected when the pin does not match:
// pinning lives in VerifyConnection, which crypto/tls also runs for PSK
// handshakes. Both configs below accept the ticket at the TLS layer (shared
// ticket keys, matching CA pools) and differ only in the pin.
func TestTLSResumptionEnforcesPinOnResumedHandshake(t *testing.T) {
	server, client, other := mustPair(t, roleServer), mustPair(t, roleClient), mustPair(t, roleClient)
	base := resumableServerTLSConfig(server, client.cert, []string{protocol.ALPNHTTP})
	srv := newTLSTestServer(t, base)
	cache := newClientSessionCache()
	if _, err := resumeDial(srv.addr(), resumableClient(client, server, cache)); err != nil {
		t.Fatalf("seed dial: %v", err)
	}
	waitCounts(t, srv, 1)

	// Server side: same ticket keys (Clone shares them), pin moved to a
	// different client certificate.
	strict := base.Clone()
	strict.VerifyConnection = verifyPinCallback(pinOf(other.der), protocol.CodeTLSPeerMismatch)
	strictSrv := newTLSTestServer(t, strict)
	if _, err := resumeDial(strictSrv.addr(), resumableClient(client, server, cache)); err == nil {
		t.Fatal("resumed handshake accepted although the server pin does not match")
	}
	waitCounts(t, strictSrv, 1)
	sv, ok := strictSrv.lastVerify()
	if !ok || !sv.DidResume {
		t.Fatal("rejection did not come from VerifyConnection on a resumed handshake")
	}
	strictSrv.mu.Lock()
	if len(strictSrv.failed) != 1 || !strings.Contains(strictSrv.failed[0].Error(), "pin does not match") {
		t.Errorf("server failures = %v, want one pin mismatch", strictSrv.failed)
	}
	strictSrv.mu.Unlock()

	// Client side: the cached session verifies against RootCAs, but the pin
	// expects another server leaf.
	otherServer := mustPair(t, roleServer)
	cfg := resumableClient(client, server, cache)
	var resumedVerify bool
	cfg.VerifyConnection = func(cs tls.ConnectionState) error {
		resumedVerify = resumedVerify || cs.DidResume
		return verifyPinCallback(pinOf(otherServer.der), protocol.CodeTLSPeerMismatch)(cs)
	}
	if _, err := resumeDial(srv.addr(), cfg); err == nil || !strings.Contains(err.Error(), "pin does not match") {
		t.Fatalf("resumed handshake with a wrong client pin: err = %v, want a pin mismatch", err)
	}
	if !resumedVerify {
		t.Fatal("client VerifyConnection did not run on the resumed handshake")
	}
}

// A ticket copied from another client, without its resumption secret, is
// rejected: the PSK binder cannot be computed. The thief here has its own
// valid session state (from a server that pins the thief) and swaps in the
// victim's ticket bytes.
func TestTLSResumptionRejectsStolenTicket(t *testing.T) {
	server := mustPair(t, roleServer)
	victim, thief := mustPair(t, roleClient), mustPair(t, roleClient)
	srv := newTLSTestServer(t, resumableServerTLSConfig(server, victim.cert, []string{protocol.ALPNHTTP}))
	victimCache := newClientSessionCache()
	if _, err := resumeDial(srv.addr(), resumableClient(victim, server, victimCache)); err != nil {
		t.Fatalf("victim dial: %v", err)
	}
	waitCounts(t, srv, 1)

	thiefSrv := newTLSTestServer(t, resumableServerTLSConfig(server, thief.cert, []string{protocol.ALPNHTTP}))
	thiefCache := newClientSessionCache()
	if _, err := resumeDial(thiefSrv.addr(), resumableClient(thief, server, thiefCache)); err != nil {
		t.Fatalf("thief dial: %v", err)
	}

	victimSession, ok := victimCache.Get(ServerName)
	if !ok || victimSession == nil {
		t.Fatal("victim has no cached session")
	}
	victimTicket, _, err := victimSession.ResumptionState()
	if err != nil {
		t.Fatal(err)
	}
	thiefSession, ok := thiefCache.Get(ServerName)
	if !ok || thiefSession == nil {
		t.Fatal("thief has no cached session")
	}
	_, thiefState, err := thiefSession.ResumptionState()
	if err != nil {
		t.Fatal(err)
	}
	forged, err := tls.NewResumptionState(victimTicket, thiefState)
	if err != nil {
		t.Fatal(err)
	}
	forgedCache := newClientSessionCache()
	forgedCache.Put(ServerName, forged)

	before, _ := srv.counts()
	_, err = resumeDial(srv.addr(), resumableClient(thief, server, forgedCache))
	if err == nil {
		t.Fatal("stolen ticket was accepted")
	}
	_, failed := waitCounts(t, srv, before+1)
	if failed == 0 {
		t.Fatal("server did not record the rejected handshake")
	}
	srv.mu.Lock()
	lastErr := srv.failed[len(srv.failed)-1]
	srv.mu.Unlock()
	t.Logf("stolen ticket rejected: client=%v server=%v", err, lastErr)
	if accepted, _ := srv.counts(); accepted != before {
		t.Errorf("server accepted %d connections, want %d", accepted, before)
	}
}

// Ticket keys are per server Config, i.e. per catsyncd run. A ticket from
// one run does not resume against another run even when every certificate
// is identical; the client silently performs a full pinned handshake.
func TestTLSResumptionDoesNotCrossServerInstances(t *testing.T) {
	server, client := mustPair(t, roleServer), mustPair(t, roleClient)
	runA := newTLSTestServer(t, resumableServerTLSConfig(server, client.cert, []string{protocol.ALPNHTTP}))
	runB := newTLSTestServer(t, resumableServerTLSConfig(server, client.cert, []string{protocol.ALPNHTTP}))
	cfg := resumableClient(client, server, newClientSessionCache())
	if _, err := resumeDial(runA.addr(), cfg); err != nil {
		t.Fatal(err)
	}
	if st, err := resumeDial(runA.addr(), cfg); err != nil || !st.DidResume {
		t.Fatalf("same-instance resume = %v, %v", st.DidResume, err)
	}
	st, err := resumeDial(runB.addr(), cfg)
	if err != nil {
		t.Fatalf("other instance dial: %v", err)
	}
	if st.DidResume {
		t.Fatal("ticket from one server instance resumed against another")
	}

	// A client from a different run (new identity, new cache) gets no
	// resumption and no connection.
	stranger := mustPair(t, roleClient)
	if _, err := resumeDial(runA.addr(), resumableClient(stranger, server, newClientSessionCache())); err == nil {
		t.Fatal("client from another run connected")
	}
}

func TestTLSWithoutServerTicketsStillWorks(t *testing.T) {
	server, client := mustPair(t, roleServer), mustPair(t, roleClient)
	srv := newTLSTestServer(t, serverTLSConfig(server, client.cert, []string{protocol.ALPNHTTP}))
	cache := newClientSessionCache()
	cfg := resumableClient(client, server, cache)
	for i := 0; i < 3; i++ {
		st, err := resumeDial(srv.addr(), cfg)
		if err != nil {
			t.Fatalf("dial %d: %v", i, err)
		}
		if st.DidResume {
			t.Fatalf("dial %d resumed although the server issues no tickets", i)
		}
	}
	if s, ok := cache.Get(ServerName); ok && s != nil {
		t.Error("client cached a session although the server issued no tickets")
	}
}

func TestDataDialTimingErrorCode(t *testing.T) {
	var buf bytes.Buffer
	r := &timingRecorder{enc: json.NewEncoder(&buf)}
	r.dataDial("tcp", dialChannelSFTP, 1500*time.Microsecond, true, nil)
	r.dataDial("tcp", dialChannelExec, time.Millisecond, false, protocol.NewError(protocol.CodeTLSPeerMismatch, "x"))
	r.dataDial("quic", dialChannelQUIC, time.Millisecond, false, errors.New("plain"))
	events := decodeTimingEvents(t, buf.Bytes())
	if len(events) != 3 {
		t.Fatalf("events = %d", len(events))
	}
	if e := events[0]; e.Event != "data_dial" || e.Transport != "tcp" || e.Channel != "sftp" ||
		e.DurationUS == nil || *e.DurationUS != 1500 || e.Resumed == nil || !*e.Resumed || e.Error != "" {
		t.Errorf("event 0 = %+v", e)
	}
	if e := events[1]; e.Resumed == nil || *e.Resumed || e.Error != protocol.CodeTLSPeerMismatch {
		t.Errorf("event 1 = %+v", e)
	}
	if e := events[2]; e.Error != "dial_failed" || e.Transport != "quic" {
		t.Errorf("event 2 = %+v", e)
	}
}

// BenchmarkPinnedDial compares a full pinned mTLS 1.3 handshake with a
// resumed one over loopback (TCP connect + handshake + one server byte).
func BenchmarkPinnedDial(b *testing.B) {
	server, _ := newCertPair(roleServer, time.Hour)
	client, _ := newCertPair(roleClient, time.Hour)
	for _, bc := range []struct {
		name      string
		resumable bool
	}{{"full", false}, {"resumed", true}} {
		b.Run(bc.name, func(b *testing.B) {
			var scfg *tls.Config
			if bc.resumable {
				scfg = resumableServerTLSConfig(server, client.cert, []string{protocol.ALPNHTTP})
			} else {
				scfg = serverTLSConfig(server, client.cert, []string{protocol.ALPNHTTP})
			}
			srv := newTLSTestServer(b, scfg)
			cfg := resumableClient(client, server, newClientSessionCache())
			if _, err := resumeDial(srv.addr(), cfg); err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				st, err := resumeDial(srv.addr(), cfg)
				if err != nil {
					b.Fatal(err)
				}
				if st.DidResume != bc.resumable {
					b.Fatalf("DidResume = %v", st.DidResume)
				}
			}
		})
	}
}

// The keep-alive race: the server drops a reused connection after reading a
// request and before answering. Stat is replayable (rpcReplayPolicy), so
// net/http replays it on a fresh connection instead of failing the call
// (which, for the detached heartbeat, would cancel the run).
func TestRPCReplaysOnStaleKeepAliveConnection(t *testing.T) {
	var (
		mu      sync.Mutex
		perConn = map[string]int{}
		dropped int
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		perConn[r.RemoteAddr]++
		n := perConn[r.RemoteAddr]
		if n == 2 {
			dropped++
		}
		mu.Unlock()
		if n == 2 {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(srv.Close)
	host := strings.TrimPrefix(srv.URL, "http://")
	c := &Client{dialAddr: host, http: newRPCHTTPClient(func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", host)
	})}
	t.Cleanup(c.http.CloseIdleConnections)
	for i := 0; i < 3; i++ {
		if _, err := c.Stat(context.Background(), "/"); err != nil {
			t.Fatalf("stat %d: %v", i, err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if dropped == 0 {
		t.Fatal("the stale-connection path was not exercised")
	}
}
