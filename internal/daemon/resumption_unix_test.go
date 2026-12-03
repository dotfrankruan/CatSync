//go:build unix

package daemon

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/dotfrankruan/CatSync/internal/daemon/protocol"
)

// startTimedServer enables CATSYNC_BENCH_TIMING for the client bootstrap and
// returns the file path.
func startTimedServer(t *testing.T, mutate func(*ServerConfig), mutateBoot func(*BootstrapConfig)) (*testServer, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "timing.jsonl")
	t.Setenv("CATSYNC_BENCH_TIMING", path)
	ts := startTestServerBoot(t, mutate, mutateBoot)
	t.Cleanup(func() {
		if ts.client.timing != nil {
			_ = ts.client.timing.file.Close()
		}
	})
	return ts, path
}

func readTimingFile(t *testing.T, path string) []timingEvent {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return decodeTimingEvents(t, data)
}

func dataDials(events []timingEvent, channel string) []timingEvent {
	var out []timingEvent
	for _, e := range events {
		if e.Event == timingDataDial && e.Channel == channel {
			out = append(out, e)
		}
	}
	return out
}

func TestDialSFTPResumesTLSSession(t *testing.T) {
	sftpPath := ResolveSFTPPath("")
	if sftpPath == "" {
		t.Skip("sftp-server is not installed")
	}
	ts, timingPath := startTimedServer(t, func(cfg *ServerConfig) { cfg.SFTPPath = sftpPath }, nil)
	c := ts.client
	// An RPC reads a response, so the client processes the server's
	// post-handshake session ticket.
	if _, err := c.Stat(context.Background(), "/"); err != nil {
		t.Fatal(err)
	}
	_, serverDER, err := parseSingleCertPEM([]byte(c.hello.ServerCertPEM))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		conn, err := c.DialSFTP(context.Background())
		if err != nil {
			t.Fatalf("DialSFTP %d: %v", i, err)
		}
		st := conn.(*tls.Conn).ConnectionState()
		if !st.DidResume {
			t.Errorf("DialSFTP %d did not resume", i)
		}
		if len(st.PeerCertificates) == 0 || !bytes.Equal(st.PeerCertificates[0].Raw, serverDER) {
			t.Error("resumed connection does not carry the pinned server certificate")
		}
		// Exercise the stream end to end on the resumed connection.
		sc, err := newTestSFTPClient(conn)
		if err != nil {
			t.Fatalf("sftp over resumed connection %d: %v", i, err)
		}
		_ = sc.Close()
	}
	code, stats := ts.shutdown()
	if code != 0 || !stats.Drained || stats.SFTPConns != 0 || stats.Children != 0 {
		t.Fatalf("shutdown = %d %+v", code, stats)
	}

	events := readTimingFile(t, timingPath)
	httpDials := dataDials(events, dialChannelHTTP)
	if len(httpDials) == 0 || httpDials[0].Resumed == nil || *httpDials[0].Resumed {
		t.Errorf("first http dial event = %+v, want a full handshake", httpDials)
	}
	sftpDials := dataDials(events, dialChannelSFTP)
	if len(sftpDials) != 2 {
		t.Fatalf("sftp data_dial events = %d, want 2: %+v", len(sftpDials), events)
	}
	t.Logf("loopback data_dial: first http (full) %dus, sftp (resumed) %dus and %dus",
		derefUS(httpDials[0].DurationUS), derefUS(sftpDials[0].DurationUS), derefUS(sftpDials[1].DurationUS))
	for _, e := range sftpDials {
		if e.Transport != "tcp" || e.Resumed == nil || !*e.Resumed || e.DurationUS == nil || *e.DurationUS <= 0 || e.Error != "" {
			t.Errorf("sftp data_dial = %+v", e)
		}
	}
}

func TestExecDialResumesTLSSession(t *testing.T) {
	rsyncPath := ResolveRsyncPath("")
	if rsyncPath == "" {
		t.Skip("rsync is not installed")
	}
	ts := startTestServer(t, func(cfg *ServerConfig) { cfg.RsyncPath = rsyncPath })
	c := ts.client
	if _, err := c.Stat(context.Background(), "/"); err != nil {
		t.Fatal(err)
	}
	// The server rejects this argv after the pinned handshake, which is
	// enough to observe the connection state.
	sess, err := c.Exec(context.Background(), "sh", []string{"-c", "true"})
	if err != nil {
		t.Fatalf("exec dial: %v", err)
	}
	if !sess.rw.(*tls.Conn).ConnectionState().DidResume {
		t.Error("exec dial did not resume")
	}
	_, _ = sess.Wait(context.Background())
	sess.Close()
	if code, _ := ts.shutdown(); code != 0 {
		t.Errorf("exit = %d", code)
	}
}

// rpcTrace counts new and reused RPC connections.
type rpcTrace struct{ fresh, reused atomic.Int64 }

func (r *rpcTrace) ctx() context.Context {
	return httptrace.WithClientTrace(context.Background(), &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			if info.Reused {
				r.reused.Add(1)
			} else {
				r.fresh.Add(1)
			}
		},
	})
}

func TestRPCKeepAliveReusesPinnedConnectionAndDrains(t *testing.T) {
	ts := startTestServer(t, nil)
	c := ts.client
	var tr rpcTrace
	for i := 0; i < 10; i++ {
		if _, err := c.Stat(tr.ctx(), "/"); err != nil {
			t.Fatal(err)
		}
	}
	if tr.fresh.Load() != 1 || tr.reused.Load() != 9 {
		t.Errorf("connections fresh=%d reused=%d, want 1 and 9", tr.fresh.Load(), tr.reused.Load())
	}
	// Close with the keep-alive connection idle on both sides: DRAINING must
	// not count it and must still reach a clean bye_ack.
	start := time.Now()
	code, stats := ts.shutdown()
	if code != 0 || !stats.Drained || stats.RPCActive != 0 {
		t.Fatalf("shutdown = %d %+v", code, stats)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("shutdown took %s with an idle keep-alive connection", d)
	}
}

// staleGateConn makes the keep-alive race deterministic on the client side.
// Once armed, a failed Read (the server's close arriving on net/http's
// background read) is held back until the client has written its next
// request, so the transport reuses the connection the server already
// closed, writes the whole request, and only then sees EOF. That is exactly
// the case net/http retries only for replayable requests.
type staleGateConn struct {
	net.Conn
	armed     atomic.Bool
	readFail  chan struct{} // closed when the held Read failed
	wrote     chan struct{} // closed by the first Write after the failure
	failOnce  sync.Once
	wroteOnce sync.Once
	heldWrite atomic.Bool
}

func newStaleGateConn(c net.Conn) *staleGateConn {
	return &staleGateConn{Conn: c, readFail: make(chan struct{}), wrote: make(chan struct{})}
}

func (g *staleGateConn) Read(p []byte) (int, error) {
	n, err := g.Conn.Read(p)
	if err != nil && g.armed.Load() {
		g.failOnce.Do(func() { close(g.readFail) })
		select {
		case <-g.wrote:
		case <-time.After(10 * time.Second):
		}
	}
	return n, err
}

func (g *staleGateConn) Write(p []byte) (int, error) {
	n, err := g.Conn.Write(p)
	select {
	case <-g.readFail:
		g.heldWrite.Store(true)
		g.wroteOnce.Do(func() { close(g.wrote) })
	default:
	}
	return n, err
}

// The server's idle monitor (test IdleTimeout 2s) really closes the idle
// keep-alive connection; staleGateConn keeps the client from noticing until
// it has sent the next request on it. Each RPC kind must survive by
// replaying on a fresh connection. Without the replay marker on these
// routes the call fails, so this test pins markReplayable.
func TestRPCSurvivesServerClosingIdleKeepAlive(t *testing.T) {
	root := t.TempDir()
	writeFile(t, filepath.Join(root, "a.txt"), "alpha")
	for _, tc := range []struct {
		name string
		call func(context.Context, *Client) error
	}{
		{"post", func(ctx context.Context, c *Client) error { _, err := c.Stat(ctx, root); return err }},
		{"stream", func(ctx context.Context, c *Client) error {
			_, err := c.Hash(ctx, []string{filepath.Join(root, "a.txt")})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := startTestServer(t, nil)
			c := ts.client
			var (
				mu    sync.Mutex
				gates []*staleGateConn
			)
			c.http.CloseIdleConnections()
			c.http = newRPCHTTPClient(func(ctx context.Context) (net.Conn, error) {
				conn, err := c.dialData(ctx, c.httpTLS, protocol.ALPNHTTP)
				if err != nil {
					return nil, err
				}
				g := newStaleGateConn(conn)
				mu.Lock()
				gates = append(gates, g)
				mu.Unlock()
				return g, nil
			})
			if err := tc.call(context.Background(), c); err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			if len(gates) != 1 {
				t.Fatalf("connections = %d, want 1", len(gates))
			}
			stale := gates[0]
			mu.Unlock()
			stale.armed.Store(true)
			select {
			case <-stale.readFail:
			case <-time.After(10 * time.Second):
				t.Fatal("server did not close the idle keep-alive connection")
			}
			var tr rpcTrace
			if err := tc.call(tr.ctx(), c); err != nil {
				t.Fatalf("rpc on a connection the server closed: %v", err)
			}
			if !stale.heldWrite.Load() {
				t.Fatal("the request was not written to the stale connection; the race was not exercised")
			}
			if tr.reused.Load() != 1 || tr.fresh.Load() != 1 {
				t.Errorf("connections reused=%d fresh=%d, want one stale reuse and one fresh replay", tr.reused.Load(), tr.fresh.Load())
			}
			if code, _ := ts.shutdown(); code != 0 {
				t.Errorf("exit = %d", code)
			}
		})
	}
}

// Idle keep-alive RPC connections must not use up MaxConns: the server
// evicts them before refusing a data connection. With MaxConns 3, a burst
// of concurrent RPCs leaves idle connections behind (one pooled, others
// closing, possibly one the client dialed but pooled unused), yet three
// SFTP streams still open. A fourth is a real capacity refusal and must be
// reported as such, not as TLS_PEER_MISMATCH.
//
// The SFTP dials start only once the client has no dial in progress and
// the server reports every remaining RPC connection evictable, so the
// outcome does not depend on how fast net/http and the server's
// connection goroutines run.
func TestIdleRPCConnectionsDoNotExhaustMaxConns(t *testing.T) {
	sftpPath := ResolveSFTPPath("")
	if sftpPath == "" {
		t.Skip("sftp-server is not installed")
	}
	const maxConns = 3
	srvCh := make(chan *server, 1)
	ts, timingPath := startTimedServer(t, func(cfg *ServerConfig) {
		cfg.SFTPPath = sftpPath
		cfg.Limits.MaxConns = maxConns
		cfg.testHookServer = func(s *server) { srvCh <- s }
	}, nil)
	var srv *server
	select {
	case srv = <-srvCh:
	case <-time.After(5 * time.Second):
		t.Fatal("the server hook did not run")
	}
	c := ts.client
	dials := countRPCDials(c)
	ctx := context.Background()
	var wg sync.WaitGroup
	// maxConns-1 concurrent RPCs: the bootstrap probe connection may still
	// be registered, and a just-dialed RPC connection is not evictable.
	errs := make(chan error, maxConns)
	for i := 0; i < maxConns-1; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := c.Stat(ctx, "/")
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent stat: %v", err)
		}
	}
	// One more sequential RPC so an idle keep-alive connection is certain.
	if _, err := c.Stat(ctx, "/"); err != nil {
		t.Fatal(err)
	}
	rpcConns := waitRPCConnsEvictable(t, srv, dials)
	if rpcConns == 0 {
		t.Fatal("no RPC connection is registered; the test would not exercise eviction")
	}
	evictedBefore := srv.counters.rpcIdleEvicted.Load()
	var streams []io.Closer
	defer func() {
		for _, s := range streams {
			_ = s.Close()
		}
	}()
	for i := 0; i < maxConns; i++ {
		conn, err := c.DialSFTP(ctx)
		if err != nil {
			t.Fatalf("DialSFTP %d with idle RPC connections at MaxConns %d: %v", i, maxConns, err)
		}
		sc, err := newTestSFTPClient(conn)
		if err != nil {
			t.Fatalf("sftp %d: %v", i, err)
		}
		streams = append(streams, sc, conn)
	}
	if srv.counters.rpcIdleEvicted.Load() == evictedBefore {
		t.Errorf("%d SFTP streams opened next to %d RPC connections at MaxConns %d without an eviction", maxConns, rpcConns, maxConns)
	}
	_, err := c.DialSFTP(ctx)
	if err == nil {
		t.Fatal("DialSFTP beyond MaxConns succeeded")
	}
	var pe *protocol.Error
	if !errors.As(err, &pe) || pe.Code != protocol.CodeControlChannelLost || !strings.Contains(pe.Message, "--max-conns") {
		t.Fatalf("over-capacity DialSFTP = %v, want %s naming --max-conns", err, protocol.CodeControlChannelLost)
	}
	for _, s := range streams {
		_ = s.Close()
	}
	streams = nil
	// With the streams gone, RPCs work again. The server releases the
	// slots as the sftp-server children exit, so allow a short window.
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err := c.Stat(ctx, "/")
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("stat after releasing streams: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if code, _ := ts.shutdown(); code != 0 {
		t.Errorf("exit = %d", code)
	}
	var refused int
	for _, e := range dataDials(readTimingFile(t, timingPath), dialChannelSFTP) {
		if e.Error == "" {
			continue
		}
		refused++
		if e.Error != protocol.CodeControlChannelLost || e.Reason != dialReasonPeerClosed {
			t.Errorf("refused sftp data_dial = error %q reason %q, want %s/%s", e.Error, e.Reason, protocol.CodeControlChannelLost, dialReasonPeerClosed)
		}
	}
	if refused != 1 {
		t.Errorf("failed sftp data_dial events = %d, want 1", refused)
	}
}

// countRPCDials wraps the client's RPC transport dialer and returns the
// number of dials in progress. Call it before the client sends RPCs.
func countRPCDials(c *Client) *atomic.Int64 {
	var n atomic.Int64
	tr := c.http.Transport.(*http.Transport)
	dial := tr.DialContext
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		n.Add(1)
		defer n.Add(-1)
		return dial(ctx, network, addr)
	}
	return &n
}

// waitRPCConnsEvictable waits until the client has no RPC dial in
// progress, the server has no pending handshake, and admit could evict
// every registered RPC connection right away. It returns how many RPC
// connections are registered then.
func waitRPCConnsEvictable(t *testing.T, s *server, dials *atomic.Int64) int {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		ready, n, state := true, 0, ""
		if d := dials.Load(); d != 0 {
			ready = false
			state = fmt.Sprintf("client dials in progress=%d", d)
		}
		s.mu.Lock()
		if len(s.pending) != 0 {
			ready = false
			state += fmt.Sprintf(" pending=%d", len(s.pending))
		}
		now := time.Now()
		for c := range s.conns {
			if !c.rpc {
				continue
			}
			n++
			if e, _ := c.rpcEvictability(now); e != rpcEvictableNow {
				ready = false
				state += fmt.Sprintf(" rpc conn evictability=%d", e)
			}
		}
		s.mu.Unlock()
		if ready {
			return n
		}
		if now.After(deadline) {
			t.Fatalf("RPC connections did not become evictable: %s", state)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// The QUIC listener must not issue session tickets: QUIC is the only place
// crypto/tls supports 0-RTT. The test dials the real listener of a running
// QUIC server with a session cache and requires that no ticket arrives and
// a second connection does not resume.
func TestQUICListenerIssuesNoTickets(t *testing.T) {
	ts := startTestServerQUIC(t, nil)
	c := bootstrapQUIC(t, ts)
	cache := &recordingSessionCache{ClientSessionCache: newClientSessionCache()}
	cfg := c.quicTLS.Clone()
	cfg.ClientSessionCache = cache
	for i := 0; i < 2; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		qc, err := quic.DialAddr(ctx, c.dialAddr, cfg, &quic.Config{HandshakeIdleTimeout: 5 * time.Second})
		cancel()
		if err != nil {
			t.Fatalf("dial %d: %v", i, err)
		}
		if qc.ConnectionState().TLS.DidResume {
			t.Errorf("QUIC dial %d resumed a TLS session", i)
		}
		// Tickets travel right after the handshake; wait for the
		// server's close of this extra connection, which comes later.
		select {
		case <-qc.Context().Done():
		case <-time.After(2 * time.Second):
		}
		_ = qc.CloseWithError(0, "")
	}
	if n := cache.puts.Load(); n != 0 {
		t.Errorf("QUIC listener issued %d session ticket(s)", n)
	}
	if code, _ := ts.shutdown(); code != 0 {
		t.Errorf("exit = %d", code)
	}
}

type recordingSessionCache struct {
	tls.ClientSessionCache
	puts atomic.Int64
}

func (r *recordingSessionCache) Put(key string, cs *tls.ClientSessionState) {
	if cs != nil {
		r.puts.Add(1)
	}
	r.ClientSessionCache.Put(key, cs)
}

// After handoff the heartbeat RPC is the only liveness authority. With
// keep-alive it rides an idle pinned connection; the detached bye must still
// drain cleanly with that connection open.
func TestDetachedHeartbeatAndByeWithKeepAlive(t *testing.T) {
	ts, timingPath := startTimedServer(t,
		func(cfg *ServerConfig) { cfg.DetachOnHandoff = true },
		func(b *BootstrapConfig) { b.RequestHandoff = true })
	c := ts.client
	if !c.detached.Load() {
		t.Fatal("client did not detach")
	}
	// Several heartbeat periods (100ms) and well past ControlTimeout/3.
	time.Sleep(1500 * time.Millisecond)
	if _, err := c.Stat(context.Background(), "/"); err != nil {
		t.Fatalf("rpc after detached heartbeats: %v", err)
	}
	code, stats := ts.shutdown()
	if code != 0 || !stats.Drained || stats.RPCActive != 0 {
		t.Fatalf("shutdown = %d %+v", code, stats)
	}
	// ~15 heartbeats plus handoff, stat, and bye must not need one TLS
	// handshake each.
	if n := len(dataDials(readTimingFile(t, timingPath), dialChannelHTTP)); n > 6 {
		t.Errorf("http data dials = %d, want keep-alive reuse", n)
	}
}

func derefUS(p *int64) int64 {
	if p == nil {
		return -1
	}
	return *p
}
