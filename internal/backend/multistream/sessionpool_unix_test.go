//go:build unix

package multistream

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/pkg/sftp"

	"github.com/dotfrankruan/CatSync/internal/target"
)

// eventLog collects SessionEvents for assertions.
type eventLog struct {
	mu  sync.Mutex
	evs []SessionEvent
}

func (l *eventLog) add(ev SessionEvent) {
	l.mu.Lock()
	l.evs = append(l.evs, ev)
	l.mu.Unlock()
}

func (l *eventLog) find(kind SessionEventKind) []SessionEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []SessionEvent
	for _, ev := range l.evs {
		if ev.Kind == kind {
			out = append(out, ev)
		}
	}
	return out
}

// sessionCounter tracks OnSession deltas and their peak.
type sessionCounter struct {
	mu         sync.Mutex
	open, peak int
}

func (c *sessionCounter) observe(delta int) {
	c.mu.Lock()
	c.open += delta
	if c.open > c.peak {
		c.peak = c.open
	}
	c.mu.Unlock()
}

func (c *sessionCounter) snapshot() (open, peak int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.open, c.peak
}

// sftpArgvs returns the recorded argv of every SFTP subsystem invocation in
// dial order.
func sftpArgvs(t *testing.T, dir string) [][]string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "argvs"))
	if err != nil {
		return nil
	}
	var out [][]string
	for _, line := range strings.Split(strings.TrimRight(string(data), "\n"), "\n") {
		args := strings.Split(line, "\x00")
		if !isCommandArgv(args) {
			out = append(out, args)
		}
	}
	return out
}

func argvHasBatchMode(args []string) bool {
	for i, a := range args {
		if a == "-o" && i+1 < len(args) && args[i+1] == "BatchMode=yes" {
			return true
		}
	}
	return false
}

// waitFor polls cond until it holds or the deadline passes.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func newTestPool(t *testing.T, ctx context.Context, cfg SFTPConfig, size int) *SessionPool {
	t.Helper()
	p, err := NewSessionPool(ctx, cfg, size)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// TestSessionPoolFirstSessionFailureAborts: the first session failing fails
// the waiting Acquire exactly like WithClients (named session, nothing
// leaked); the next Acquire starts a fresh attempt.
func TestSessionPoolFirstSessionFailureAborts(t *testing.T) {
	dir := t.TempDir()
	cfg := helperConfig(t, dir, envFailNth+"=1")
	p := newTestPool(t, context.Background(), cfg, 3)
	if _, err := p.Acquire(context.Background(), 3); err == nil || !strings.Contains(err.Error(), "session 0") {
		t.Fatalf("Acquire with a failing first session = %v, want an error naming session 0", err)
	}
	if st := p.Stats(); st.Established != 0 || st.Started != 1 {
		t.Errorf("stats = %+v, want exactly one failed dial and nothing established", st)
	}
	assertAllDead(t, dir, 1)
	// A later Acquire retries from scratch (the helper fails only the
	// first invocation).
	l, err := p.Acquire(context.Background(), 3)
	if err != nil {
		t.Fatalf("second Acquire: %v", err)
	}
	if _, err := l.Primary().Stat("/"); err != nil {
		t.Fatal(err)
	}
	l.Release()
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	assertAllDead(t, dir, 2)
}

// TestSessionPoolLeaseBeforeRampCompletes: a lease is granted (and data can
// flow) once the first session and the BatchMode probe are up; the rest of
// the sessions join the lease in the background as they come up.
func TestSessionPoolLeaseBeforeRampCompletes(t *testing.T) {
	dir := t.TempDir()
	gate := filepath.Join(t.TempDir(), "open")
	cfg := helperConfig(t, dir, envGateFrom+"=3", envGate+"="+gate)
	p := newTestPool(t, context.Background(), cfg, 4)
	l, err := p.Acquire(context.Background(), 4)
	if err != nil {
		t.Fatal(err)
	}
	if st := p.Stats(); st.Established != 2 {
		t.Fatalf("established at lease time = %d, want 2 (first session + probe; the rest is gated)", st.Established)
	}
	var mu sync.Mutex
	var joined []int
	stop := l.Follow(func(session int, c *sftp.Client) {
		if _, err := c.Stat("/"); err != nil {
			t.Errorf("joined session %d unusable: %v", session, err)
		}
		mu.Lock()
		joined = append(joined, session)
		mu.Unlock()
	})
	// The primary works while the ramp is still blocked.
	if _, err := l.Primary().Stat("/"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(gate, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "sessions 2 and 3 to join the lease", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(joined) == 3
	})
	stop()
	mu.Lock()
	// The probe's session is the lease's first non-primary; the two ramp
	// sessions are dialed concurrently and may join in either order.
	if len(joined) != 3 || joined[0] != 1 || joined[1]+joined[2] != 5 || joined[1] == joined[2] {
		t.Errorf("joined = %v, want [1 2 3] or [1 3 2]", joined)
	}
	mu.Unlock()
	l.Release()
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	assertAllDead(t, dir, 4)
	// Interactive-auth rule: only the very first dial may prompt.
	argvs := sftpArgvs(t, dir)
	if len(argvs) != 4 {
		t.Fatalf("sftp dials = %d, want 4", len(argvs))
	}
	if argvHasBatchMode(argvs[0]) {
		t.Errorf("first dial %q carries BatchMode; it must keep the user's interactive auth", argvs[0])
	}
	for i, a := range argvs[1:] {
		if !argvHasBatchMode(a) {
			t.Errorf("dial %d %q lacks -o BatchMode=yes; background dials must never prompt", i+1, a)
		}
	}
}

// TestSessionPoolEagerWhenBatchModeFails: if the BatchMode probe fails (the
// configuration needs a password, PIN, or other input), the pool keeps the
// historical behavior: every session is dialed in the foreground, without
// BatchMode, before any lease is granted, so no prompt can appear once data
// (and progress output) flows.
func TestSessionPoolEagerWhenBatchModeFails(t *testing.T) {
	dir := t.TempDir()
	cfg := helperConfig(t, dir, envRejectBatch+"=1")
	events := &eventLog{}
	cfg.OnEvent = events.add
	p := newTestPool(t, context.Background(), cfg, 3)
	l, err := p.Acquire(context.Background(), 3)
	if err != nil {
		t.Fatal(err)
	}
	if st := p.Stats(); st.Established != 3 || st.Failed != 1 {
		t.Errorf("stats at lease time = %+v, want all 3 sessions up front and the failed probe", st)
	}
	l.Release()
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	argvs := sftpArgvs(t, dir)
	if len(argvs) != 4 {
		t.Fatalf("sftp dials = %d, want 4 (first, probe, two eager)", len(argvs))
	}
	for i, a := range argvs {
		if got, want := argvHasBatchMode(a), i == 1; got != want {
			t.Errorf("dial %d BatchMode = %v, want %v", i, got, want)
		}
	}
	failed := events.find(EventDialFailed)
	if len(failed) != 1 || !failed[0].Probe || failed[0].Ramp {
		t.Errorf("dial failures = %+v, want exactly the probe", failed)
	}
	assertAllDead(t, dir, 4)
}

// TestSessionPoolDaemonTransportRampsWithoutProbe: a Dial transport never
// prompts, so the first lease is granted after one session and no probe is
// dialed.
func TestSessionPoolDaemonTransportRampsWithoutProbe(t *testing.T) {
	var mu sync.Mutex
	dials := 0
	release := make(chan struct{})
	cfg := SFTPConfig{Dial: func(ctx context.Context) (io.ReadWriteCloser, func(), error) {
		mu.Lock()
		dials++
		n := dials
		mu.Unlock()
		if n > 1 {
			select {
			case <-release:
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
		}
		return startPipeSFTPServer()
	}}
	p := newTestPool(t, context.Background(), cfg, 3)
	l, err := p.Acquire(context.Background(), 3)
	if err != nil {
		t.Fatal(err)
	}
	if st := p.Stats(); st.Established != 1 {
		t.Errorf("established at lease time = %d, want 1", st.Established)
	}
	close(release)
	waitFor(t, "the background ramp", func() bool { return p.Stats().Established == 3 })
	l.Release()
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
}

// startPipeSFTPServer serves an in-process SFTP server over net.Pipe, the
// shape of a daemon data connection.
func startPipeSFTPServer() (io.ReadWriteCloser, func(), error) {
	c1, c2 := net.Pipe()
	srv, err := sftp.NewServer(c2)
	if err != nil {
		return nil, nil, err
	}
	go func() {
		_ = srv.Serve()
		_ = c2.Close()
	}()
	return c1, func() { _ = c1.Close() }, nil
}

// TestSessionPoolLaterFailureDegrades: a ramp dial failing stops the ramp
// and is reported, but the transfer completes correctly on the sessions
// already up, and the pool never retries the failed dial. The ramp dials
// DefaultDialConcurrency sessions at once; they all fail, and nothing is
// dialed after the first failure although the pool has room for more.
func TestSessionPoolLaterFailureDegrades(t *testing.T) {
	env := newTransferEnv(t, 96<<10, 8<<10)
	dir := t.TempDir()
	env.opts.SFTP = helperConfig(t, dir, envRealServer+"=1", envFailFrom+"=3")
	events := &eventLog{}
	env.opts.SFTP.OnEvent = events.add
	env.opts.Streams, env.opts.Workers = 8, 8
	env.opts.CheckpointPath = env.ckptPath
	if _, err := Transfer(context.Background(), env.sourceAbs, env.sourceRel, env.final(), env.opts); err != nil {
		t.Fatalf("Transfer with a failing third session: %v", err)
	}
	got, err := os.ReadFile(env.final())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, patternBytes(96<<10)) {
		t.Error("final content mismatch")
	}
	const ramp = DefaultDialConcurrency
	failed := events.find(EventDialFailed)
	sessions := map[int]bool{}
	for _, ev := range failed {
		if !ev.Ramp || !ev.Background {
			t.Errorf("dial failure %+v is not a background ramp dial", ev)
		}
		sessions[ev.Session] = true
	}
	if len(failed) != ramp || len(sessions) != ramp || !sessions[2] || !sessions[1+ramp] {
		t.Errorf("dial failures = %+v, want background sessions 2..%d", failed, 1+ramp)
	}
	if n := len(sftpArgvs(t, dir)); n != 2+ramp {
		t.Errorf("sftp dials = %d, want %d (the ramp stops after the failure)", n, 2+ramp)
	}
	assertAllDead(t, dir, 2+ramp)
	if len(events.find(EventFirstWrite)) != 1 || len(events.find(EventFirstChunkWritten)) != 1 {
		t.Error("first-write timing events missing or repeated")
	}
}

// TestSessionPoolPeakRespected: live sessions (counting a dial in flight)
// never exceed the pool size, also with several files sharing the pool, and
// the OnSession count balances to zero after Close.
func TestSessionPoolPeakRespected(t *testing.T) {
	env := newTransferEnv(t, 64<<10, 8<<10)
	counter := &sessionCounter{}
	dir := t.TempDir()
	cfg := helperConfig(t, dir, envRealServer+"=1")
	cfg.OnSession = counter.observe
	const size = 3
	p := newTestPool(t, context.Background(), cfg, size)
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			opts := env.opts
			opts.SFTP, opts.Pool = cfg, p
			opts.Streams, opts.Workers = 2, 2
			opts.CheckpointPath = filepath.Join(t.TempDir(), "ckpt")
			final := path.Join(env.remoteDir, fmt.Sprintf("f%d.bin", i))
			if _, err := Transfer(context.Background(), env.sourceAbs, env.sourceRel, final, opts); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("Transfer: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	open, peak := counter.snapshot()
	if peak > size || p.Stats().Peak > size {
		t.Errorf("peak sessions = %d (stats %d), want at most %d", peak, p.Stats().Peak, size)
	}
	if open != 0 {
		t.Errorf("open sessions after Close = %d, want 0", open)
	}
	assertAllDead(t, dir, 1)
}

// TestSharedPoolReusesSessionsAcrossFiles: files sharing a pool open their
// own handles on the same sessions instead of dialing their own: far fewer
// session starts than files × streams, and every file is byte-exact.
func TestSharedPoolReusesSessionsAcrossFiles(t *testing.T) {
	env := newTransferEnv(t, 40<<10, 8<<10)
	dir := t.TempDir()
	cfg := helperConfig(t, dir, envRealServer+"=1")
	const files, streams = 6, 2
	p := newTestPool(t, context.Background(), cfg, streams)
	for i := 0; i < files; i++ {
		opts := env.opts
		opts.SFTP, opts.Pool = cfg, p
		opts.Streams, opts.Workers = streams, streams
		opts.CheckpointPath = filepath.Join(t.TempDir(), "ckpt")
		final := path.Join(env.remoteDir, fmt.Sprintf("f%d.bin", i))
		if _, err := Transfer(context.Background(), env.sourceAbs, env.sourceRel, final, opts); err != nil {
			t.Fatalf("file %d: %v", i, err)
		}
		got, err := os.ReadFile(final)
		if err != nil || !bytes.Equal(got, patternBytes(40<<10)) {
			t.Fatalf("file %d content mismatch (%v)", i, err)
		}
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	dials := len(sftpArgvs(t, dir))
	if dials > streams || dials >= files*streams {
		t.Errorf("sftp dials = %d, want at most %d (pool size), far below files×streams = %d", dials, streams, files*streams)
	}
	assertAllDead(t, dir, 1)
}

// TestSessionPoolLostSessionNotReused: a session whose ssh process dies is
// reaped, reported, and never handed to another lease; in background mode
// a replacement is dialed.
func TestSessionPoolLostSessionNotReused(t *testing.T) {
	dir := t.TempDir()
	cfg := helperConfig(t, dir)
	events := &eventLog{}
	cfg.OnEvent = events.add
	p := newTestPool(t, context.Background(), cfg, 2)
	l, err := p.Acquire(context.Background(), 2)
	if err != nil {
		t.Fatal(err)
	}
	l.Release()
	waitFor(t, "two sessions", func() bool { return len(poolPids(t, dir)) >= 2 })
	victim := poolPids(t, dir)[1] // session 1 (dial order)
	if err := syscall.Kill(victim, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the loss to be noticed", func() bool { return p.Stats().Lost == 1 })
	waitFor(t, "the replacement", func() bool { return p.Stats().Live == 2 })
	if lost := events.find(EventSessionLost); len(lost) != 1 || lost[0].Session != 1 {
		t.Errorf("lost events = %+v, want session 1", lost)
	}
	l2, err := p.Acquire(context.Background(), 2)
	if err != nil {
		t.Fatal(err)
	}
	seen := []int{l2.PrimaryIndex()}
	var mu sync.Mutex
	stop := l2.Follow(func(session int, c *sftp.Client) {
		mu.Lock()
		seen = append(seen, session)
		mu.Unlock()
		if _, err := c.Stat("/"); err != nil {
			t.Errorf("session %d unusable: %v", session, err)
		}
	})
	waitFor(t, "both sessions", func() bool { mu.Lock(); defer mu.Unlock(); return len(seen) == 2 })
	stop()
	for _, s := range seen {
		if s == 1 {
			t.Errorf("dead session 1 handed out again (lease sessions %v)", seen)
		}
	}
	l2.Release()
	if err := p.Close(); err != nil {
		t.Errorf("Close: %v (a lost session's own exit status is not a teardown error)", err)
	}
	assertAllDead(t, dir, 3)
}

// TestSessionPoolCancelDuringBackgroundDialReapsAll: cancelling while a
// background dial is in flight reaps every process, including the one still
// dialing.
func TestSessionPoolCancelDuringBackgroundDialReapsAll(t *testing.T) {
	dir := t.TempDir()
	gate := filepath.Join(t.TempDir(), "never")
	cfg := helperConfig(t, dir, envGateFrom+"=3", envGate+"="+gate)
	ctx, cancel := context.WithCancel(context.Background())
	p := newTestPool(t, ctx, cfg, 4)
	l, err := p.Acquire(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the gated background dial to start", func() bool { return len(poolPids(t, dir)) >= 3 })
	cancel()
	if _, err := l.Primary().Stat("/"); err == nil {
		t.Error("SFTP call after cancellation succeeded, want an error")
	}
	l.Release()
	done := make(chan struct{})
	go func() { _ = p.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("Close hung on a cancelled background dial")
	}
	assertAllDead(t, dir, 3)
	if _, err := p.Acquire(context.Background(), 1); !errors.Is(err, ErrSessionPoolClosed) {
		t.Errorf("Acquire after Close = %v, want ErrSessionPoolClosed", err)
	}
}

// TestSessionPoolCloseStopsPendingDial: when the work finishes before the
// ramp does, Close aborts every dial in flight (DefaultDialConcurrency of
// them), reaps them, and dials nothing more.
func TestSessionPoolCloseStopsPendingDial(t *testing.T) {
	dir := t.TempDir()
	gate := filepath.Join(t.TempDir(), "never")
	cfg := helperConfig(t, dir, envGateFrom+"=3", envGate+"="+gate)
	events := &eventLog{}
	cfg.OnEvent = events.add
	p := newTestPool(t, context.Background(), cfg, 8)
	l, err := p.Acquire(context.Background(), 8)
	if err != nil {
		t.Fatal(err)
	}
	const started = 2 + DefaultDialConcurrency
	waitFor(t, "the gated background dials to start", func() bool { return len(poolPids(t, dir)) >= started })
	l.Release()
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if n := len(poolPids(t, dir)); n != started {
		t.Errorf("helpers started = %d, want %d (no dial after Close)", n, started)
	}
	if failed := events.find(EventDialFailed); len(failed) != 0 {
		t.Errorf("dial aborted by Close reported as a failure: %+v", failed)
	}
	if st := p.Stats(); st.Established != 2 || st.Live != 0 {
		t.Errorf("stats after Close = %+v, want 2 established, none live", st)
	}
	assertAllDead(t, dir, started)
}

// TestSessionPoolPreCancelledStartsNothing mirrors the WithClients
// guarantee.
func TestSessionPoolPreCancelledStartsNothing(t *testing.T) {
	dir := t.TempDir()
	cfg := helperConfig(t, dir)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p := newTestPool(t, ctx, cfg, 2)
	if _, err := p.Acquire(ctx, 2); !errors.Is(err, context.Canceled) {
		t.Fatalf("Acquire = %v, want wrapped context.Canceled", err)
	}
	_ = p.Close()
	if _, err := os.Stat(filepath.Join(dir, "pids")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a helper started despite the pre-cancelled context: %v", err)
	}
}

// TestSessionPoolRejectsBadSize keeps the WithClients bounds.
func TestSessionPoolRejectsBadSize(t *testing.T) {
	cfg := helperConfig(t, t.TempDir())
	for _, n := range []int{0, -1, MaxSFTPStreams + 1} {
		if _, err := NewSessionPool(context.Background(), cfg, n); err == nil {
			t.Errorf("size %d accepted", n)
		}
	}
}

// TestTransferSessionDiesMidCopyThenResume: the only session of a pool dies
// mid-copy (the server accepts no other session). The file fails exactly as
// with a private session — no chunk is claimed beyond what was synced — and
// a later Resume on a fresh pool completes byte-exact from the checkpoint.
func TestTransferSessionDiesMidCopyThenResume(t *testing.T) {
	const size = 512 << 10
	env := newTransferEnv(t, size, 32<<10)
	dir := t.TempDir()
	env.opts.SFTP = helperConfig(t, dir, envRealServer+"=1", envFailFrom+"=2", envDieAfter+"=200000")
	env.opts.Streams, env.opts.Workers = 2, 2
	env.opts.CheckpointPath = env.ckptPath
	p := newTestPool(t, context.Background(), env.opts.SFTP, 2)
	env.opts.Pool = p
	_, err := Transfer(context.Background(), env.sourceAbs, env.sourceRel, env.final(), env.opts)
	if err == nil {
		t.Fatal("Transfer over a dying session = nil, want error")
	}
	// The watcher records the loss asynchronously (the file may notice the
	// broken connection first).
	waitFor(t, "the lost session to be recorded", func() bool { return p.Stats().Lost == 1 })
	if err := p.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	assertAllDead(t, dir, 1)
	ckpt, err := LoadCheckpoint(env.ckptPath)
	if err != nil {
		t.Fatalf("checkpoint must survive the failure: %v", err)
	}
	if len(ckpt.Completed) == 16 {
		t.Fatal("every chunk completed despite the dead session")
	}
	if _, err := os.Stat(env.final()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("final published despite the failure: %v", err)
	}

	resume := env.opts
	resume.Pool = nil
	resume.SFTP = helperConfig(t, t.TempDir(), envRealServer+"=1")
	if _, err := Resume(context.Background(), env.sourceAbs, env.sourceRel, env.ckptPath, env.final(), resume); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	got, err := os.ReadFile(env.final())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, patternBytes(size)) {
		t.Error("final content mismatch after resume")
	}
}

// TestBatchModeArgv: BatchMode goes right before -T, so -6 and -p keep the
// leading positions other tooling expects, and the subsystem request stays
// last.
func TestBatchModeArgv(t *testing.T) {
	cfg := SFTPConfig{Dest: target.Destination{User: "u", Host: "h", Path: "/d"}, IPv6: true, Port: 2222}
	argv, err := cfg.Command()
	if err != nil {
		t.Fatal(err)
	}
	got := fmt.Sprint(batchModeArgv(argv))
	if want := "[ssh -6 -p 2222 -o BatchMode=yes -T -s u@h sftp]"; got != want {
		t.Errorf("argv = %s, want %s", got, want)
	}
	if fmt.Sprint(argv) != "[ssh -6 -p 2222 -T -s u@h sftp]" {
		t.Errorf("batchModeArgv modified its input: %v", argv)
	}
}
