//go:build unix

package daemon

import (
	"bytes"
	"context"
	"crypto/tls"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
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

// The server's idle monitor closes a silent keep-alive connection (test
// IdleTimeout is 2s). The next RPC must still succeed: the client either saw
// the close or replays the idempotent request on a fresh connection.
func TestRPCSurvivesServerClosingIdleKeepAlive(t *testing.T) {
	ts := startTestServer(t, nil)
	c := ts.client
	if _, err := c.Stat(context.Background(), "/"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Second)
	var tr rpcTrace
	if _, err := c.Stat(tr.ctx(), "/"); err != nil {
		t.Fatalf("rpc after server idle close: %v", err)
	}
	if tr.fresh.Load() == 0 {
		t.Error("expected a fresh connection after the server closed the idle one")
	}
	if code, _ := ts.shutdown(); code != 0 {
		t.Errorf("exit = %d", code)
	}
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
