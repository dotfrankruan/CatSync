//go:build unix

package executor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/daemon"
	"github.com/dotfrankruan/CatSync/internal/process"
	"github.com/dotfrankruan/CatSync/internal/state"
	"github.com/dotfrankruan/CatSync/internal/target"
	"github.com/dotfrankruan/CatSync/internal/testutil/mockexec"
)

// hangingManifestScript scripts every manifest-shaped ssh command (the
// destination manifest and remote source discovery both start with
// "if [ -d") to hang with one grandchild, writing ready once both are up.
func hangingManifestScript(ready, childDir string) string {
	return fmt.Sprintf("match=if [ -d\nready_file=%s\nspawn_children=1\nchild_pid_dir=%s\nsleep_ms=30000\n", ready, childDir)
}

// cancelWhenFile cancels once path exists, giving up (and cancelling) after
// 30s so a broken test cannot hang.
func cancelWhenFile(path string, cancel context.CancelFunc) {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
}

// assertPlanningInterrupted checks the error class of a cancelled planning
// step: the dedicated sentinel and the context error, never a fallback.
func assertPlanningInterrupted(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, ErrPlanningInterrupted) {
		t.Fatalf("error = %v, want ErrPlanningInterrupted", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want it to wrap context.Canceled", err)
	}
}

// assertNoRuns proves nothing was persisted in the state directory.
func assertNoRuns(t *testing.T, stateDir string) {
	t.Helper()
	store, err := state.NewStore(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := store.List()
	if err != nil && !errors.Is(err, state.ErrNoRuns) {
		t.Fatal(err)
	}
	if len(runs) != 0 {
		t.Fatalf("state directory holds %d run(s) after an interrupted plan, want none: %+v", len(runs), runs)
	}
}

// assertGone proves every recorded grandchild of the cancelled manifest
// command is dead once the call returned.
func assertGone(t *testing.T, childDir string, want int) {
	t.Helper()
	pids, err := mockexec.ReadChildPids(childDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(pids) != want {
		t.Fatalf("recorded %d grandchild pid(s), want %d", len(pids), want)
	}
	for _, pid := range pids {
		if mockexec.ProcessAlive(pid) == nil {
			t.Errorf("grandchild %d of the cancelled manifest command survived", pid)
		}
	}
}

// assertAllInvocationsGone proves no mock process started for this test is
// still alive.
func assertAllInvocationsGone(t *testing.T, h *harness) {
	t.Helper()
	for _, inv := range h.invocations() {
		if mockexec.ProcessAlive(inv.PID) == nil {
			t.Errorf("%s %v (pid %d) survived", inv.Tool, inv.Args, inv.PID)
		}
	}
}

// TestSyncInterruptDuringDestManifestRecordsNoRun is the regression for
// Ctrl-C while the destination manifest is collected. The cancelled
// collection used to count as "manifest unavailable", so the run was
// recorded with an all-rsync conservative plan that every later invocation
// resumed. Now nothing is recorded and the same command plans the full
// native/parallel assignment.
func TestSyncInterruptDuringDestManifestRecordsNoRun(t *testing.T) {
	h := newHarness(t)
	h.writeSrc("small.txt", 10)
	h.writeSrc("big.bin", 2048)
	ready := filepath.Join(t.TempDir(), "ready")
	childDir := t.TempDir()
	h.writeScript("ssh", hangingManifestScript(ready, childDir))
	h.writeScript("rsync", "exit=0")

	cfg := h.configNative()
	cfg.Verify = state.VerifyNone
	var stderr bytes.Buffer
	cfg.Stderr = &stderr

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go cancelWhenFile(ready, cancel)
	run, err := Sync(ctx, cfg)
	assertPlanningInterrupted(t, err)
	if run != nil {
		t.Fatalf("Sync returned run %s for an interrupted plan", run.ID)
	}
	if strings.Contains(stderr.String(), "planning conservatively") {
		t.Errorf("an interrupted manifest was reported as unavailable:\n%s", stderr.String())
	}
	assertNoRuns(t, h.stateDir)
	assertGone(t, childDir, 1)
	assertAllInvocationsGone(t, h)
	if got := len(toolInvocations(h.invocations(), "rsync")); got != 0 {
		t.Errorf("rsync ran %d time(s) after an interrupted plan", got)
	}
	// The destination lock was released.
	store, err := state.NewStore(h.stateDir)
	if err != nil {
		t.Fatal(err)
	}
	lock, err := store.LockDestination(state.Destination{User: "u", Host: "h", Path: cfg.Dest.Path})
	if err != nil {
		t.Fatalf("destination lock still held: %v", err)
	}
	if err := lock.Unlock(); err != nil {
		t.Fatal(err)
	}

	// The same command again: a fresh plan with real destination metadata.
	post := h.writeManifest("post", manifestContent(h.newFileRecord("small.txt"), h.newFileRecord("big.bin")))
	h.scriptSSHFreshDest(post)
	h.resetScriptCounters("ssh")
	stderr.Reset()
	cfg.Env = h.nativeEnv(mockexec.EnvSFTPHoldData + "=2")
	run, err = Sync(context.Background(), cfg)
	if err != nil {
		t.Fatalf("rerun Sync: %v\n%s", err, stderr.String())
	}
	if run.Status != state.StatusCompleted {
		t.Fatalf("rerun status = %s (%q), want completed", run.Status, run.Error)
	}
	if strings.Contains(stderr.String(), "planning conservatively") {
		t.Errorf("rerun planned conservatively:\n%s", stderr.String())
	}
	backends := map[string]state.Backend{}
	for _, task := range run.Tasks {
		backends[task.Path] = task.Backend
	}
	if backends["big.bin"] != state.BackendMSCP || backends["small.txt"] != state.BackendFPSync {
		t.Errorf("rerun backends = %v, want big.bin=mscp (native multistream) and small.txt=fpsync (native parallel)", backends)
	}
	want, err := os.ReadFile(filepath.Join(h.src, "big.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(h.remoteDir, "big.bin")); err != nil || !bytes.Equal(got, want) {
		t.Errorf("big.bin at the destination: err %v, content equal %v", err, bytes.Equal(got, want))
	}
	store2, err := state.NewStore(h.stateDir)
	if err != nil {
		t.Fatal(err)
	}
	if runs, err := store2.List(); err != nil || len(runs) != 1 {
		t.Errorf("runs after rerun = %d (%v), want exactly the fresh one", len(runs), err)
	}
}

// TestSyncCancelledBeforeManifestRecordsNoRun: a cancellation that lands
// before the manifest command starts (during the local walk or the
// transport setup) makes the collection fail without running ssh. That,
// too, is an interruption and not an unavailable manifest.
func TestSyncCancelledBeforeManifestRecordsNoRun(t *testing.T) {
	h := newHarness(t)
	h.writeSrc("small.txt", 10)
	h.writeSrc("big.bin", 2048)
	h.writeScript("ssh", "match=if [ -d\nexit=42\n")
	h.writeScript("rsync", "exit=0")
	cfg := h.config()
	var stderr bytes.Buffer
	cfg.Stderr = &stderr
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	run, err := Sync(ctx, cfg)
	assertPlanningInterrupted(t, err)
	if run != nil {
		t.Fatalf("Sync returned run %s", run.ID)
	}
	if strings.Contains(stderr.String(), "planning conservatively") {
		t.Errorf("stderr:\n%s", stderr.String())
	}
	assertNoRuns(t, h.stateDir)
	if invs := h.invocations(); len(invs) != 0 {
		t.Errorf("a pre-cancelled sync started %d subprocess(es): %v", len(invs), invs)
	}
}

// TestSyncDeadlineDuringDestManifestRecordsNoRun: the caller's deadline is
// a cancellation like a signal.
func TestSyncDeadlineDuringDestManifestRecordsNoRun(t *testing.T) {
	h := newHarness(t)
	h.writeSrc("big.bin", 2048)
	ready := filepath.Join(t.TempDir(), "ready")
	childDir := t.TempDir()
	h.writeScript("ssh", hangingManifestScript(ready, childDir))
	h.writeScript("rsync", "exit=0")
	cfg := h.config()
	var stderr bytes.Buffer
	cfg.Stderr = &stderr
	// The deadline expires once the manifest command is running, so a
	// loaded host cannot expire it before ssh started.
	ctx := newExpiringContext()
	go cancelWhenFile(ready, ctx.expire)
	_, err := Sync(ctx, cfg)
	if !errors.Is(err, ErrPlanningInterrupted) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Sync = %v, want ErrPlanningInterrupted wrapping context.DeadlineExceeded", err)
	}
	if strings.Contains(stderr.String(), "planning conservatively") {
		t.Errorf("stderr:\n%s", stderr.String())
	}
	assertNoRuns(t, h.stateDir)
	assertGone(t, childDir, 1)
}

// expiringContext is a context whose deadline the test expires by hand: it
// reports context.DeadlineExceeded once expire is called.
type expiringContext struct {
	context.Context
	done chan struct{}
	once sync.Once
}

func newExpiringContext() *expiringContext {
	return &expiringContext{Context: context.Background(), done: make(chan struct{})}
}

func (c *expiringContext) expire() { c.once.Do(func() { close(c.done) }) }

func (c *expiringContext) Done() <-chan struct{} { return c.done }

func (c *expiringContext) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

// TestPlanInterruptDuringDestManifest: the plan command reports an
// interruption instead of a conservative plan with unknown metadata.
func TestPlanInterruptDuringDestManifest(t *testing.T) {
	h := newHarness(t)
	h.writeSrc("small.txt", 10)
	h.writeSrc("big.bin", 2048)
	ready := filepath.Join(t.TempDir(), "ready")
	childDir := t.TempDir()
	h.writeScript("ssh", hangingManifestScript(ready, childDir))
	cfg := h.config()
	var stderr bytes.Buffer
	cfg.Stderr = &stderr
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go cancelWhenFile(ready, cancel)
	out, err := Plan(ctx, cfg)
	assertPlanningInterrupted(t, err)
	if out != nil {
		t.Fatalf("Plan returned an outcome (manifest known %v) for an interrupted plan", out.ManifestKnown)
	}
	if strings.Contains(stderr.String(), "planning conservatively") {
		t.Errorf("stderr:\n%s", stderr.String())
	}
	assertGone(t, childDir, 1)
	assertAllInvocationsGone(t, h)
}

// TestSyncRealManifestFailureStillFallsBack: a manifest command that runs
// and fails (here: no GNU find on the remote end) while the run is live
// keeps the conservative all-rsync plan, recorded exactly as before.
func TestSyncRealManifestFailureStillFallsBack(t *testing.T) {
	h := newHarness(t)
	h.writeSrc("small.txt", 10)
	h.writeSrc("big.bin", 2048)
	noFind := filepath.Join(t.TempDir(), "stderr")
	if err := os.WriteFile(noFind, []byte("find: unknown predicate `-printf'\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	post := h.writeManifest("post", manifestContent(h.newFileRecord("small.txt"), h.newFileRecord("big.bin")))
	h.writeScript("ssh", `match=if [ -d
nth=1
stderr_file=`+noFind+`
exit=1
---
match=if [ -d
stdout_file=`+post+`
`)
	h.writeScript("rsync", "exit=0")
	cfg := h.config()
	var stderr bytes.Buffer
	cfg.Stderr = &stderr
	run, err := Sync(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if !strings.Contains(stderr.String(), "remote manifest unavailable; planning conservatively") ||
		!strings.Contains(stderr.String(), "unknown predicate") {
		t.Errorf("stderr lacks the conservative-plan warning with the cause:\n%s", stderr.String())
	}
	if run.Status != state.StatusCompleted {
		t.Fatalf("run = %s (%q), want completed", run.Status, run.Error)
	}
	for _, task := range run.Tasks {
		if task.Backend != state.BackendRsync {
			t.Errorf("task %s backend = %s, want rsync (conservative)", task.Path, task.Backend)
		}
	}

	// The plan command reports the same fallback.
	h.resetScriptCounters("ssh")
	stderr.Reset()
	out, err := Plan(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if out.ManifestKnown || out.ManifestErr == nil || errors.Is(out.ManifestErr, ErrPlanningInterrupted) {
		t.Errorf("plan manifest known=%v err=%v, want unknown with the real cause", out.ManifestKnown, out.ManifestErr)
	}
}

// TestSyncInterruptDuringRemoteSourceDiscovery covers downloads: Ctrl-C
// while the remote source is listed records nothing, and the rerun plans
// the native backend.
func TestSyncInterruptDuringRemoteSourceDiscovery(t *testing.T) {
	if !mockexec.SFTPServerAvailable() {
		t.Skip("real sftp-server is unavailable")
	}
	h := newHarness(t)
	const name = "interrupted-download.bin"
	remote := filepath.Join(h.remoteDir, name)
	want := bytes.Repeat([]byte("d"), 8192)
	if err := os.WriteFile(remote, want, 0o640); err != nil {
		t.Fatal(err)
	}
	h.writeScript("rsync", "exit=0")
	cfg := h.configNative()
	cfg.Direction = target.RemoteToLocal
	cfg.SourceDir = h.src
	cfg.Dest = target.Destination{User: "u", Host: "h", Path: remote}
	cfg.Verify = state.VerifyNone
	cfg.Streams = 1
	// The emulated remote end answers source discovery from the real
	// filesystem. The first invocation's discovery hangs like a slow
	// login; the login log shows when it is running.
	loginLog := filepath.Join(t.TempDir(), "logins")
	first := cfg
	first.Env = h.nativeEnv(mockexec.EnvSSHHelperDelayMS+"=30000", mockexec.EnvSSHLoginLog+"="+loginLog)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go cancelWhenFile(loginLog, cancel)
	start := time.Now()
	run, err := Sync(ctx, first)
	assertPlanningInterrupted(t, err)
	if run != nil {
		t.Fatalf("Sync returned run %s", run.ID)
	}
	if elapsed := time.Since(start); elapsed > 20*time.Second {
		t.Errorf("Sync took %s: the discovery command was not interrupted", elapsed)
	}
	assertNoRuns(t, h.stateDir)
	logins, err := os.ReadFile(loginLog)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(logins)), "\n") {
		var pid int
		if _, err := fmt.Sscanf(line, "start %d", &pid); err == nil && mockexec.ProcessAlive(pid) == nil {
			t.Errorf("discovery ssh %d survived the interruption", pid)
		}
	}

	run, err = Sync(context.Background(), cfg)
	if err != nil {
		t.Fatalf("rerun Sync: %v", err)
	}
	if run.Status != state.StatusCompleted || len(run.Tasks) != 1 || run.Tasks[0].Backend != state.BackendMSCP {
		t.Fatalf("rerun = %s tasks %+v, want completed with one native multistream task", run.Status, run.Tasks)
	}
	got, err := os.ReadFile(filepath.Join(h.src, name))
	if err != nil || !bytes.Equal(got, want) {
		t.Errorf("downloaded file: err %v, equal %v", err, bytes.Equal(got, want))
	}
}

// TestSyncInterruptDuringSSHMuxStartup: Ctrl-C while the private ssh master
// is starting. The master start gives up quietly, and the manifest command
// then fails on the cancelled context without running; neither may turn
// into a conservative plan, and the master must not leak.
func TestSyncInterruptDuringSSHMuxStartup(t *testing.T) {
	mux := newMuxEnv(t)
	h := newHarness(t)
	h.writeSrc("small.txt", 10)
	h.writeSrc("big.bin", 2048)
	h.writeScript("ssh", "match=if [ -d\nexit=42\n")
	h.writeScript("rsync", "exit=0")
	cfg := h.config()
	cfg.Env = append(cfg.Env, mux.env(), mockexec.EnvMuxStartSleepMS+"=30000")
	cfg.SSHMux = "auto"
	var stderr bytes.Buffer
	cfg.Stderr = &stderr
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Emulated invocations are logged when they finish, so the -G probe
	// appearing means the (30s) master start comes next or is running.
	go func() {
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			invs, _ := mockexec.ReadInvocations(h.logPath)
			if len(classifySSH(invs).probe) > 0 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	run, err := Sync(ctx, cfg)
	assertPlanningInterrupted(t, err)
	if run != nil {
		t.Fatalf("Sync returned run %s", run.ID)
	}
	if elapsed := time.Since(start); elapsed > 20*time.Second {
		t.Errorf("Sync took %s: the master start was not interrupted", elapsed)
	}
	k := classifySSH(h.invocations())
	if len(k.probe) != 1 {
		t.Errorf("ssh -G probes = %d, want 1", len(k.probe))
	}
	for _, inv := range k.aux {
		if strings.Contains(strings.Join(inv.Args, "\x00"), "if [ -d") {
			t.Errorf("the manifest command ran after the interruption: %v", inv.Args)
		}
	}
	if strings.Contains(stderr.String(), "planning conservatively") || strings.Contains(stderr.String(), "connection sharing is unavailable") {
		t.Errorf("an interrupted startup was reported as a capability failure:\n%s", stderr.String())
	}
	assertNoRuns(t, h.stateDir)
	mux.assertCleanedUp()
	assertAllInvocationsGone(t, h)
}

// TestSyncInterruptDuringDestManifestOverSSHMux: the manifest runs as a
// session on the private master; cancelling it records nothing, and the
// master is stopped.
func TestSyncInterruptDuringDestManifestOverSSHMux(t *testing.T) {
	mux := newMuxEnv(t)
	h := newHarness(t)
	h.writeSrc("small.txt", 10)
	ready := filepath.Join(t.TempDir(), "ready")
	childDir := t.TempDir()
	h.writeScript("ssh", hangingManifestScript(ready, childDir))
	h.writeScript("rsync", "exit=0")
	cfg := h.config()
	cfg.Env = append(cfg.Env, mux.env())
	cfg.SSHMux = "auto"
	var stderr bytes.Buffer
	cfg.Stderr = &stderr
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go cancelWhenFile(ready, cancel)
	run, err := Sync(ctx, cfg)
	assertPlanningInterrupted(t, err)
	if run != nil {
		t.Fatalf("Sync returned run %s", run.ID)
	}
	if strings.Contains(stderr.String(), "planning conservatively") {
		t.Errorf("stderr:\n%s", stderr.String())
	}
	k := classifySSH(h.invocations())
	if len(k.master) != 1 || len(k.exit) != 1 {
		t.Errorf("master starts = %d, -O exit = %d; want 1 each", len(k.master), len(k.exit))
	}
	for _, inv := range k.aux {
		if strings.Contains(strings.Join(inv.Args, "\x00"), "if [ -d") && !strings.Contains(strings.Join(inv.Args, "\x00"), "ControlPath=") {
			t.Errorf("manifest did not use the master: %v", inv.Args)
		}
	}
	assertNoRuns(t, h.stateDir)
	assertGone(t, childDir, 1)
	mux.assertCleanedUp()
}

// blockingDaemonTransport is a bootstrap transport whose SSH session never
// produces a server hello, like a remote login waiting on the network.
type blockingDaemonTransport struct{ started chan struct{} }

func (b *blockingDaemonTransport) Start(ctx context.Context) (daemon.ControlSession, error) {
	close(b.started)
	<-ctx.Done()
	return nil, fmt.Errorf("ssh bootstrap: %w", ctx.Err())
}

// TestSyncInterruptDuringDaemonBootstrap: cancelling the daemon bootstrap
// during planning records nothing and reports an interruption.
func TestSyncInterruptDuringDaemonBootstrap(t *testing.T) {
	tr := &blockingDaemonTransport{started: make(chan struct{})}
	old := newDaemonControlTransport
	newDaemonControlTransport = func(daemonTransportOptions) daemon.ControlTransport { return tr }
	t.Cleanup(func() { newDaemonControlTransport = old })
	src := t.TempDir()
	if err := os.WriteFile(filepath.Join(src, "a.bin"), make([]byte, 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := daemonTestConfig(t, target.LocalToRemote, src, t.TempDir(), state.BackendAuto, 2, 2)
	cfg.Stderr = &bytes.Buffer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-tr.started
		cancel()
	}()
	run, err := Sync(ctx, cfg)
	assertPlanningInterrupted(t, err)
	if run != nil {
		t.Fatalf("Sync returned run %s", run.ID)
	}
	assertNoRuns(t, cfg.StateDir)
}

// TestPlanningInterruptedClassification pins which step errors count as an
// interruption: only a done caller context or an explicit cancellation in
// the error chain. Exit statuses, signals not caused by the context, and
// internal timeouts of a live run stay genuine failures and keep their
// fallbacks.
func TestPlanningInterruptedClassification(t *testing.T) {
	live := context.Background()
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()
	exitErr := &process.ExitError{Name: "ssh", Code: 1}
	cases := []struct {
		name   string
		ctx    context.Context
		err    error
		want   bool
		wantIs error
	}{
		{"nil error", cancelled, nil, false, nil},
		{"exit status, live", live, exitErr, false, nil},
		{"exit status, cancelled", cancelled, exitErr, true, context.Canceled},
		{"wrapped cancel, cancelled", cancelled, fmt.Errorf("process: ssh: %w", context.Canceled), true, context.Canceled},
		{"inner cancel, live", live, fmt.Errorf("rpc: %w", context.Canceled), true, context.Canceled},
		{"inner timeout, live", live, fmt.Errorf("rpc: %w", context.DeadlineExceeded), false, nil},
		{"caller deadline", expired, errors.New("connection reset"), true, context.DeadlineExceeded},
		{"text only, live", live, errors.New("context canceled"), false, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := planningInterrupted(c.ctx, "step", c.err)
			if (got != nil) != c.want {
				t.Fatalf("planningInterrupted = %v, want interrupted=%v", got, c.want)
			}
			if got == nil {
				return
			}
			if !errors.Is(got, ErrPlanningInterrupted) || !errors.Is(got, c.wantIs) {
				t.Errorf("error %v does not wrap ErrPlanningInterrupted and %v", got, c.wantIs)
			}
			if !strings.Contains(got.Error(), c.err.Error()) {
				t.Errorf("error %q lost the step error %q", got, c.err)
			}
		})
	}
}
