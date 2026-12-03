//go:build unix

package multistream

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/process"
)

// interruptEnv is a tree of files copied over one shared pool, upload
// (local src -> remote dst) or download (remote src -> local dst); the
// fake ssh serves the real sftp-server on this host, so "remote" is a
// local directory too.
type interruptEnv struct {
	base  string
	names []string
	chunk uint64
}

func newInterruptEnv(t *testing.T, files int, size, chunk uint64) *interruptEnv {
	t.Helper()
	if !realServerAvailable() {
		t.Skipf("real sftp-server %s not available; skipping real-server test", sftpServerBin())
	}
	env := &interruptEnv{base: t.TempDir(), chunk: chunk}
	for _, dir := range []string{"src", "dst", "state"} {
		if err := os.MkdirAll(filepath.Join(env.base, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < files; i++ {
		name := fmt.Sprintf("f%d.bin", i)
		// Distinct content per file, so a mixed-up resume cannot pass.
		data := patternBytes(size)
		data[0] = byte(i)
		if err := os.WriteFile(env.src(name), data, 0o644); err != nil {
			t.Fatal(err)
		}
		env.names = append(env.names, name)
	}
	return env
}

func (e *interruptEnv) src(name string) string  { return filepath.Join(e.base, "src", name) }
func (e *interruptEnv) dst(name string) string  { return filepath.Join(e.base, "dst", name) }
func (e *interruptEnv) rel(name string) string  { return "src/" + name }
func (e *interruptEnv) ckpt(name string) string { return filepath.Join(e.base, "state", name+".json") }

// transferFn runs one fresh file transfer (Transfer or Download).
type transferFn func(ctx context.Context, env *interruptEnv, name string, opts TransferOptions) error

// resumeFn resumes one file from its checkpoint (Resume or ResumeDownload).
type resumeFn func(ctx context.Context, env *interruptEnv, name string, opts TransferOptions) error

func uploadFile(ctx context.Context, env *interruptEnv, name string, opts TransferOptions) error {
	_, err := Transfer(ctx, env.src(name), env.rel(name), env.dst(name), opts)
	return err
}

func resumeUpload(ctx context.Context, env *interruptEnv, name string, opts TransferOptions) error {
	_, err := Resume(ctx, env.src(name), env.rel(name), env.ckpt(name), env.dst(name), opts)
	return err
}

func downloadFile(ctx context.Context, env *interruptEnv, name string, opts TransferOptions) error {
	_, err := Download(ctx, env.src(name), env.rel(name), env.dst(name), opts)
	return err
}

func resumeDownload(ctx context.Context, env *interruptEnv, name string, opts TransferOptions) error {
	_, err := ResumeDownload(ctx, env.src(name), env.rel(name), env.ckpt(name), env.dst(name), opts)
	return err
}

// isInterruptNoise reports whether ev is a warning a deliberate interrupt
// must not produce: the executor turns each of these kinds into a warning.
func isInterruptNoise(ev SessionEvent) bool {
	switch ev.Kind {
	case EventHandleJoinFailed, EventSessionLost, EventDialFailed:
		return true
	}
	return ev.Err != nil && (errors.Is(ev.Err, os.ErrClosed) || strings.Contains(ev.Err.Error(), "already closed"))
}

// interruptWhileRamping copies files files of streams sessions each over
// one shared pool whose sessions log in slowly (so the pool is still
// ramping), with each chunk paced (pace, or the extra knobs) so the files
// are mid-copy, interrupts the run as soon as the first chunk is durable, and
// checks that the interrupt is quiet and that resume is byte-exact.
//
// Cancellation closes every session's read end; files that stop first hand
// their now-dead sessions to files that are still copying, whose late joins
// then fail ("file already closed", "broken pipe"). Before the fix those
// failures were reported as EventHandleJoinFailed, and Close returned the
// cancelled sessions' teardown errors; the executor printed both.
func interruptWhileRamping(t *testing.T, run transferFn, resume resumeFn, pace time.Duration, extra ...string) {
	const files, streams = 8, 4
	env := newInterruptEnv(t, files, 2<<20, 64<<10)
	cfg := helperConfig(t, t.TempDir(), append([]string{envRealServer + "=1", envDialDelayMS + "=60"}, extra...)...)
	var (
		mu     sync.Mutex
		events []SessionEvent
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var (
		cancelOnce      sync.Once
		pool            *SessionPool
		establishedThen int
	)
	cfg.OnEvent = func(ev SessionEvent) {
		mu.Lock()
		events = append(events, ev)
		durable := false
		for _, e := range events {
			durable = durable || e.Kind == EventFirstChunkWritten
		}
		mu.Unlock()
		// Interrupt once data is durable and half the pool is up: the
		// files run on several sessions each and the other half is
		// still being dialed.
		if established := pool.Stats().Established; durable && established >= pool.Size()/2 {
			cancelOnce.Do(func() {
				establishedThen = established
				cancel()
			})
		}
	}
	pool = newTestPool(t, ctx, cfg, files*streams)
	pool.ExpectLeases(files, files)

	errs := make([]error, files)
	var wg sync.WaitGroup
	for i, name := range env.names {
		wg.Add(1)
		go func() {
			defer wg.Done()
			opts := TransferOptions{SFTP: cfg, Pool: pool, Streams: streams, ChunkSize: env.chunk, CheckpointPath: env.ckpt(name)}
			if pace > 0 {
				opts.OnProgress = func(uint64) { time.Sleep(pace) }
			}
			errs[i] = run(ctx, env, name, opts)
		}()
	}
	wg.Wait()
	closeErr := pool.Close()

	if ctx.Err() == nil {
		t.Fatal("every file finished before the interrupt; the test did not interrupt anything")
	}
	if establishedThen >= pool.Size() {
		t.Errorf("all %d sessions were up when the interrupt landed; want an interrupt while the pool ramps", pool.Size())
	}
	interrupted := 0
	for i, err := range errs {
		if err == nil {
			continue // finished before the interrupt
		}
		interrupted++
		if !errors.Is(err, context.Canceled) {
			t.Errorf("%s: %v, want an interrupt (context.Canceled)", env.names[i], err)
		}
	}
	if interrupted == 0 {
		t.Fatal("no file was interrupted")
	}
	if closeErr != nil {
		t.Errorf("Close after the interrupt = %v, want nil (the interrupt tore the sessions down)", closeErr)
	}
	mu.Lock()
	for _, ev := range events {
		if isInterruptNoise(ev) {
			t.Errorf("interrupt reported pool degradation: %s session %d: %v", ev.Kind, ev.Session, ev.Err)
		}
	}
	mu.Unlock()

	// Resume every interrupted file on a fresh pool: byte-exact.
	rcfg := helperConfig(t, t.TempDir(), envRealServer+"=1")
	for i, name := range env.names {
		if errs[i] == nil {
			continue
		}
		opts := TransferOptions{SFTP: rcfg, Streams: streams, ChunkSize: env.chunk, CheckpointPath: env.ckpt(name)}
		err := resume(context.Background(), env, name, opts)
		if errors.Is(err, ErrRemoteTempMissing) || errors.Is(err, ErrLocalTempMissing) {
			// Interrupted before its temp existed. With nothing recorded,
			// the executor restarts such a file from scratch; do the same.
			ckpt, lerr := LoadCheckpoint(env.ckpt(name))
			if lerr != nil || len(ckpt.Completed) != 0 {
				t.Fatalf("%s: temp missing with checkpoint %+v (%v)", name, ckpt, lerr)
			}
			if rerr := os.Remove(env.ckpt(name)); rerr != nil {
				t.Fatal(rerr)
			}
			err = run(context.Background(), env, name, opts)
		}
		if err != nil {
			t.Fatalf("%s: resume: %v", name, err)
		}
	}
	for _, name := range env.names {
		want, err := os.ReadFile(env.src(name))
		if err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(env.dst(name))
		if err != nil {
			t.Fatalf("%s not published after resume: %v", name, err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("%s content mismatch after resume", name)
		}
	}
}

// TestTransferInterruptWhileRampingIsQuiet: the upload direction (writer
// pool). Writes are throttled so the files are mid-copy at the interrupt.
func TestTransferInterruptWhileRampingIsQuiet(t *testing.T) {
	interruptWhileRamping(t, uploadFile, resumeUpload, 0, envRateBps+"=1048576")
}

// TestDownloadInterruptWhileRampingIsQuiet: the download direction (reader
// pool). Reads are not throttled by the fake ssh, so each chunk is paced
// locally instead.
func TestDownloadInterruptWhileRampingIsQuiet(t *testing.T) {
	interruptWhileRamping(t, downloadFile, resumeDownload, 60*time.Millisecond)
}

// lateJoinMismatch runs one file on a 3-session pool whose third session
// (after session 0 and the BatchMode probe) is held back, so it joins the
// running file late (the probe session may join late as well). The copy is held at its first write until change has
// altered the object the late handle validates; then the session is let
// in. Nothing is cancelled. The late handle must poison the transfer and
// still be reported, exactly as before the fix.
func lateJoinMismatch(t *testing.T, run transferFn, change func(env *interruptEnv, name string) error, wantErr error) {
	env := newInterruptEnv(t, 1, 512<<10, 64<<10)
	name := env.names[0]
	gate := filepath.Join(t.TempDir(), "gate")
	cfg := helperConfig(t, t.TempDir(), envRealServer+"=1", envGateFrom+"=3", envGate+"="+gate)
	joinFailed := make(chan SessionEvent, 4)
	cfg.OnEvent = func(ev SessionEvent) {
		if ev.Kind == EventHandleJoinFailed {
			joinFailed <- ev
		}
	}
	pool := newTestPool(t, context.Background(), cfg, 3)
	defer pool.Close()
	var once sync.Once
	var changeErr error
	opts := TransferOptions{SFTP: cfg, Pool: pool, Streams: 3, Workers: 1, ChunkSize: env.chunk, CheckpointPath: env.ckpt(name)}
	opts.OnProgress = func(uint64) {
		once.Do(func() {
			if changeErr = change(env, name); changeErr != nil {
				return
			}
			if err := os.WriteFile(gate, nil, 0o600); err != nil {
				changeErr = err
				return
			}
			// Hold the copy until the late handle has tried to join.
			select {
			case ev := <-joinFailed:
				joinFailed <- ev
			case <-time.After(20 * time.Second):
			}
		})
	}
	err := run(context.Background(), env, name, opts)
	if changeErr != nil {
		t.Fatal(changeErr)
	}
	if !errors.Is(err, wantErr) {
		t.Errorf("transfer = %v, want %v (the late handle poisons the copy)", err, wantErr)
	}
	select {
	case ev := <-joinFailed:
		// Session 2 always joins late; the probe session (1) may too.
		if ev.Session < 1 || !errors.Is(ev.Err, wantErr) && !errors.Is(ev.Err, errSourceMismatch) {
			t.Errorf("join failure = %+v, want a late session with the mismatch as its cause", ev)
		}
	default:
		t.Error("a late handle that found a changed object was not reported")
	}
	if _, err := os.Stat(env.dst(name)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("published despite the change: %v", err)
	}
}

// TestTransferLateJoinTempChangeReported: upload; the remote temp grows
// before the late handle opens it.
func TestTransferLateJoinTempChangeReported(t *testing.T) {
	lateJoinMismatch(t, uploadFile, func(env *interruptEnv, name string) error {
		temps, err := filepath.Glob(filepath.Join(env.base, "dst", ".catsync-tmp-"+name+"-*"))
		if err != nil || len(temps) != 1 {
			return fmt.Errorf("remote temp = %v (%v), want one", temps, err)
		}
		return os.Truncate(temps[0], 512<<10+1)
	}, ErrRemoteTempMismatch)
}

// TestDownloadLateJoinSourceChangeReported: download; the remote source
// grows before the late handle opens it.
func TestDownloadLateJoinSourceChangeReported(t *testing.T) {
	lateJoinMismatch(t, downloadFile, func(env *interruptEnv, name string) error {
		return os.Truncate(env.src(name), 512<<10+1)
	}, ErrSourceChanged)
}

// TestTransferLostSessionStillReported: a session that really dies while
// nothing is cancelled is still reported as lost, and the file fails.
func TestTransferLostSessionStillReported(t *testing.T) {
	env := newInterruptEnv(t, 1, 512<<10, 32<<10)
	name := env.names[0]
	events := &eventLog{}
	cfg := helperConfig(t, t.TempDir(), envRealServer+"=1", envFailFrom+"=2", envDieAfter+"=200000")
	cfg.OnEvent = events.add
	pool := newTestPool(t, context.Background(), cfg, 2)
	opts := TransferOptions{SFTP: cfg, Pool: pool, Streams: 2, ChunkSize: env.chunk, CheckpointPath: env.ckpt(name)}
	if err := uploadFile(context.Background(), env, name, opts); err == nil {
		t.Fatal("transfer over a dying session = nil, want error")
	} else if errors.Is(err, context.Canceled) {
		t.Fatalf("transfer = %v, want a session failure, not an interrupt", err)
	}
	waitFor(t, "the lost session to be reported", func() bool { return len(events.find(EventSessionLost)) == 1 })
	if err := pool.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

// TestReportJoinFailureClassification pins which late-join failures are
// reported: everything while the transfer runs, nothing caused by an
// interrupt or by Close, and a changed temp or source always.
func TestReportJoinFailureClassification(t *testing.T) {
	closedErr := fmt.Errorf("multistream: session 3: open temp: connection lost: %w", os.ErrClosed)
	pipeErr := errors.New("multistream: session 3: open temp: failed to send packet: write |1: broken pipe")
	tempChanged := fmt.Errorf("multistream: session 3: stat temp: %w", ErrRemoteTempMismatch)
	sourceChanged := fmt.Errorf("multistream: session 3: lstat remote source: %w of 1 bytes", errSourceMismatch)
	cases := []struct {
		name                         string
		cancelCtx, cancelPool, close bool
		err                          error
		want                         bool
	}{
		{name: "running, session died (closed)", err: closedErr, want: true},
		{name: "running, session died (pipe)", err: pipeErr, want: true},
		{name: "running, temp changed", err: tempChanged, want: true},
		{name: "running, source changed", err: sourceChanged, want: true},
		{name: "transfer cancelled, closed", cancelCtx: true, err: closedErr},
		{name: "transfer cancelled, pipe", cancelCtx: true, err: pipeErr},
		{name: "transfer cancelled, context error", cancelCtx: true, err: context.Canceled},
		{name: "pool cancelled, closed", cancelPool: true, err: closedErr},
		{name: "pool closing, pipe", close: true, err: pipeErr},
		{name: "transfer cancelled, temp changed", cancelCtx: true, err: tempChanged, want: true},
		{name: "pool cancelled, source changed", cancelPool: true, err: sourceChanged, want: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			pctx, pcancel := context.WithCancel(context.Background())
			defer pcancel()
			cfg := SFTPConfig{Dial: func(context.Context) (io.ReadWriteCloser, func(), error) {
				return nil, nil, errors.New("not dialed")
			}}
			var got []SessionEvent
			cfg.OnEvent = func(ev SessionEvent) { got = append(got, ev) }
			p, err := NewSessionPool(pctx, cfg, 1)
			if err != nil {
				t.Fatal(err)
			}
			lease := &Lease{p: p}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if c.cancelCtx {
				cancel()
			}
			if c.cancelPool {
				pcancel()
			}
			if c.close {
				p.mu.Lock()
				p.closed = true
				p.mu.Unlock()
			}
			opts := &TransferOptions{SFTP: cfg}
			opts.reportJoinFailure(ctx, lease, 3, c.err)
			if reported := len(got) == 1; reported != c.want {
				t.Fatalf("reported = %v, want %v (events %+v)", reported, c.want, got)
			}
			if c.want && (got[0].Kind != EventHandleJoinFailed || got[0].Session != 3 || got[0].Err != c.err) {
				t.Errorf("event = %+v", got[0])
			}
			pcancel()
			_ = p.Close()
		})
	}
}

// TestTeardownCausedByCancel: after an interrupt, a session's teardown
// error is the interrupt's doing, except when processes survived or pipes
// stayed open.
func TestTeardownCausedByCancel(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{fmt.Errorf("process: ssh terminated: %w", context.Canceled), true},
		{fmt.Errorf("read |0: %w", os.ErrClosed), true},
		{errors.New("process: ssh exited with status 255"), true},
		{errors.Join(fmt.Errorf("process: ssh terminated: %w", context.Canceled), process.ErrDescendantsAlive), false},
		{fmt.Errorf("process: ssh: output pipes stayed open past the grace period: %w", exec.ErrWaitDelay), false},
	}
	for _, c := range cases {
		if got := teardownCausedByCancel(c.err); got != c.want {
			t.Errorf("teardownCausedByCancel(%v) = %v, want %v", c.err, got, c.want)
		}
	}
}
