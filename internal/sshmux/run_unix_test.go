//go:build unix

package sshmux

import (
	"bufio"
	"context"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/process"
	"github.com/dotfrankruan/CatSync/internal/testutil/mockexec"
)

// newScriptedHarness is newMuxHarness with an ssh script for the
// auxiliary commands and a mux event log.
func newScriptedHarness(t *testing.T, script string, extraEnv ...string) (*muxHarness, string) {
	t.Helper()
	scriptDir := t.TempDir()
	if script == "" {
		script = "exit=0\n"
	}
	if err := os.MkdirAll(filepath.Join(scriptDir, "ssh"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(scriptDir, "ssh", "config"), []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	stats := filepath.Join(t.TempDir(), "mux-stats")
	h := newMuxHarness(t, append([]string{mockexec.EnvMuxStats + "=" + stats}, extraEnv...)...)
	// Replace the harness's empty script directory with this one.
	for i, kv := range h.env {
		if strings.HasPrefix(kv, mockexec.EnvScriptDir+"=") {
			h.env[i] = mockexec.EnvScriptDir + "=" + scriptDir
		}
	}
	return h, stats
}

func readStats(t *testing.T, path string) (opens []int, refused, directAfterRefusal int) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, 0, 0
		}
		t.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		switch {
		case strings.HasPrefix(line, "open "):
			n, _ := strconv.Atoi(strings.TrimPrefix(line, "open "))
			opens = append(opens, n)
		case line == "refused":
			refused++
		case line == "direct-after-refusal":
			directAfterRefusal++
		}
	}
	return opens, refused, directAfterRefusal
}

func auxSpec(h *muxHarness, m *Master, stdout, stderr *safeBuffer, cmd string) process.Spec {
	args := append([]string{"-6", "-p", "2222"}, m.ClientOptions()...)
	args = append(args, "-T", "u@h", cmd)
	spec := process.Spec{Name: h.ssh, Args: args, Env: h.env}
	if stdout != nil {
		spec.Stdout = stdout
	}
	if stderr != nil {
		spec.Stderr = stderr
	}
	return spec
}

type safeBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *safeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func runConcurrently(t *testing.T, n int, fn func(i int) error) {
	t.Helper()
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = fn(i)
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("command %d: %v", i, err)
		}
	}
}

func directRuns(invs []mockexec.Invocation) int {
	n := 0
	for _, inv := range invs {
		for _, a := range inv.Args {
			if a == "ControlPath=none" {
				n++
			}
		}
	}
	return n
}

// TestRunCapsConcurrentSessions: with sshd's MaxSessions 2 and four
// commands at once, the default cap of two keeps every command on the
// master and none is refused.
func TestRunCapsConcurrentSessions(t *testing.T) {
	h, stats := newScriptedHarness(t, "", mockexec.EnvMuxMaxSessions+"=2", mockexec.EnvMuxHoldMS+"=150")
	m, err := Start(context.Background(), h.config())
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(context.Background())
	runConcurrently(t, 4, func(int) error { return m.Run(context.Background(), auxSpec(h, m, nil, nil, "true")) })
	opens, refused, _ := readStats(t, stats)
	if len(opens) != 4 || refused != 0 {
		t.Errorf("mux sessions opened = %d, refused = %d; want 4 and 0", len(opens), refused)
	}
	for _, n := range opens {
		if n > DefaultMaxClients {
			t.Errorf("%d sessions open at once, over the cap of %d", n, DefaultMaxClients)
		}
	}
	if directRuns(h.invocations()) != 0 || !m.Usable() {
		t.Error("a command left the master although none was refused")
	}
}

// TestRunRetriesFatalRefusalDirectly: MaxSessions 2 with four commands in
// flight (the cap raised to four) and a mux client whose refusal is fatal
// (exit 255). Every command still succeeds: refused ones are retried once
// over a direct connection, the cap shrinks to what the server allows, and
// the refusal text never reaches the caller.
func TestRunRetriesFatalRefusalDirectly(t *testing.T) {
	h, stats := newScriptedHarness(t, "", mockexec.EnvMuxMaxSessions+"=2", mockexec.EnvMuxHoldMS+"=300", mockexec.EnvMuxRefuseFatal+"=1")
	cfg := h.config()
	cfg.MaxClients = 4
	var warnings []string
	var wmu sync.Mutex
	cfg.Warn = func(s string) { wmu.Lock(); warnings = append(warnings, s); wmu.Unlock() }
	m, err := Start(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(context.Background())
	var stderr safeBuffer
	runConcurrently(t, 4, func(int) error { return m.Run(context.Background(), auxSpec(h, m, nil, &stderr, "true")) })
	_, refused, _ := readStats(t, stats)
	if refused == 0 {
		t.Fatal("no session was refused; the test did not exercise the fallback")
	}
	if got := directRuns(h.invocations()); got != refused {
		t.Errorf("direct retries = %d, want one per refusal (%d)", got, refused)
	}
	if strings.Contains(stderr.String(), "mux_client") || strings.Contains(stderr.String(), "refused") {
		t.Errorf("mux diagnostics reached the caller: %q", stderr.String())
	}
	if got := m.gate.currentLimit(); got > 2 {
		t.Errorf("cap after refusals = %d, want at most the server's 2", got)
	}
	if !m.Usable() || len(warnings) != 0 {
		t.Errorf("master abandoned after refusals it could adapt to: usable=%v warnings=%v", m.Usable(), warnings)
	}
}

// TestRunOpenSSHFallbackRefusal: OpenSSH itself falls back to a direct
// connection after "Session open refused by peer". With MaxSessions 1 the
// cap drops to one, the noise is stripped, and later commands stay on the
// master.
func TestRunOpenSSHFallbackRefusal(t *testing.T) {
	h, stats := newScriptedHarness(t, "", mockexec.EnvMuxMaxSessions+"=1", mockexec.EnvMuxHoldMS+"=300")
	m, err := Start(context.Background(), h.config())
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(context.Background())
	var stderr safeBuffer
	runConcurrently(t, 2, func(int) error { return m.Run(context.Background(), auxSpec(h, m, nil, &stderr, "true")) })
	_, refused, direct := readStats(t, stats)
	if refused != 1 || direct != 1 {
		t.Errorf("refused = %d, direct-after-refusal = %d; want 1 each", refused, direct)
	}
	if stderr.String() != "" {
		t.Errorf("mux diagnostics reached the caller: %q", stderr.String())
	}
	if got := m.gate.currentLimit(); got != 1 || !m.Usable() {
		t.Errorf("cap = %d usable = %v; want 1 and still usable", got, m.Usable())
	}
	runConcurrently(t, 3, func(int) error { return m.Run(context.Background(), auxSpec(h, m, nil, &stderr, "true")) })
	if _, refused, _ := readStats(t, stats); refused != 1 {
		t.Errorf("total refusals = %d after the cap dropped to one, want still 1", refused)
	}
}

// TestRunStopsUsingDeadMaster: after the master is SIGKILLed, the first
// command reports the stale socket, which is stripped; the master is
// marked dead with one warning, and later commands connect directly
// without touching the socket.
func TestRunStopsUsingDeadMaster(t *testing.T) {
	h, _ := newScriptedHarness(t, "")
	cfg := h.config()
	cfg.Keepalive = time.Hour
	var warnings []string
	cfg.Warn = func(s string) { warnings = append(warnings, s) }
	m, err := Start(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(context.Background())
	h.killMasters()
	h.waitMastersGone()
	var stderr safeBuffer
	if err := m.Run(context.Background(), auxSpec(h, m, nil, &stderr, "true")); err != nil {
		t.Fatalf("Run after master death: %v", err)
	}
	if stderr.String() != "" {
		t.Errorf("stale-socket noise reached the caller: %q", stderr.String())
	}
	if m.Usable() || len(warnings) != 1 || !strings.Contains(warnings[0], "Control socket connect") {
		t.Fatalf("usable = %v warnings = %v; want dead with one warning naming the cause", m.Usable(), warnings)
	}
	before := len(h.invocations())
	for i := 0; i < 2; i++ {
		if err := m.Run(context.Background(), auxSpec(h, m, nil, &stderr, "true")); err != nil {
			t.Fatal(err)
		}
	}
	invs := h.invocations()[before:]
	if directRuns(invs) != 2 {
		t.Errorf("commands after the master died = %v, want ControlPath=none on both", invs)
	}
	if len(warnings) != 1 {
		t.Errorf("warnings = %v, want exactly one", warnings)
	}
}

// TestRunRetriesWhenMasterDiesMidCommand: a master that dies while a
// command uses it makes the mux client exit 255 with nothing on stderr. The
// command is retried directly because the socket no longer answers.
func TestRunRetriesWhenMasterDiesMidCommand(t *testing.T) {
	dir := t.TempDir()
	ready, release := filepath.Join(dir, "ready"), filepath.Join(dir, "release")
	h, _ := newScriptedHarness(t, "nth=1\nready_file="+ready+"\nwait_for="+release+"\nexit=255\n---\nexit=0\n")
	cfg := h.config()
	cfg.Keepalive = time.Hour
	m, err := Start(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(context.Background())
	go func() {
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(ready); err == nil {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		h.killMasters()
		h.waitMastersGone()
		_ = os.WriteFile(release, nil, 0o600)
	}()
	if err := m.Run(context.Background(), auxSpec(h, m, nil, nil, "true")); err != nil {
		t.Fatalf("Run = %v, want the direct retry to succeed", err)
	}
	if got := directRuns(h.invocations()); got != 1 || m.Usable() {
		t.Errorf("direct retries = %d usable = %v; want 1 and dead", got, m.Usable())
	}
}

// TestRunNoRetryForRemoteFailure: exit 255 while the master is alive is the
// remote side's (or ssh's own) failure, never retried.
func TestRunNoRetryForRemoteFailure(t *testing.T) {
	h, _ := newScriptedHarness(t, "exit=255\n")
	m, err := Start(context.Background(), h.config())
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(context.Background())
	if err := m.Run(context.Background(), auxSpec(h, m, nil, nil, "true")); err == nil {
		t.Fatal("Run = nil, want the exit 255")
	}
	if directRuns(h.invocations()) != 0 || !m.Usable() {
		t.Error("a remote failure was retried or abandoned the master")
	}
}

// TestRunLeavesOtherCommandsAlone: a spec without this master's socket
// runs unchanged, and a nil Master runs everything unchanged.
func TestRunLeavesOtherCommandsAlone(t *testing.T) {
	h, _ := newScriptedHarness(t, "")
	m, err := Start(context.Background(), h.config())
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(context.Background())
	spec := process.Spec{Name: h.ssh, Args: []string{"-T", "u@h", "true"}, Env: h.env}
	if err := m.Run(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
	var nilMaster *Master
	if err := nilMaster.Run(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
	invs := h.invocations()
	for _, inv := range invs[len(invs)-2:] {
		if strings.Join(inv.Args, " ") != "-T u@h true" {
			t.Errorf("argv rewritten: %v", inv.Args)
		}
	}
}

// TestKeepaliveOutlivesControlPersist: with ControlPersist 1 s and no
// commands for three seconds, the keepalive probe keeps the master up.
func TestKeepaliveOutlivesControlPersist(t *testing.T) {
	h, _ := newScriptedHarness(t, "")
	cfg := h.config()
	cfg.Persist = time.Second
	cfg.Keepalive = 200 * time.Millisecond
	m, err := Start(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(context.Background())
	time.Sleep(3 * time.Second)
	if probeSocket(m.SocketPath()) != probeAlive || !m.Usable() {
		t.Fatal("master idled out despite the keepalive")
	}
}

// TestControlPersistEndsAbandonedMaster: without CatSync's keepalive (as
// after SIGKILL), the master exits after ControlPersist.
func TestControlPersistEndsAbandonedMaster(t *testing.T) {
	h, _ := newScriptedHarness(t, "")
	cfg := h.config()
	cfg.Persist = time.Second
	cfg.Keepalive = time.Hour
	m, err := Start(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(context.Background())
	h.waitMastersGone()
}

// TestKeepaliveMarksExitedMaster: the keepalive notices a master that
// exited and stops routing through it before any command fails on it.
func TestKeepaliveMarksExitedMaster(t *testing.T) {
	h, _ := newScriptedHarness(t, "")
	cfg := h.config()
	cfg.Keepalive = 50 * time.Millisecond
	warned := make(chan string, 4)
	cfg.Warn = func(s string) { warned <- s }
	m, err := Start(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(context.Background())
	h.killMasters()
	select {
	case msg := <-warned:
		if !strings.Contains(msg, "the master exited") || !strings.Contains(msg, "may prompt") {
			t.Errorf("warning = %q", msg)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("keepalive did not notice the dead master")
	}
	if m.Usable() {
		t.Error("master still usable after it exited")
	}
}

// TestCloseAllNow stops a running master without Close, as the second
// signal does, and a later Close still succeeds.
func TestCloseAllNow(t *testing.T) {
	h, _ := newScriptedHarness(t, "")
	m, err := Start(context.Background(), h.config())
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	CloseAllNow(EmergencyTimeout)
	if d := time.Since(start); d > EmergencyTimeout+2*time.Second {
		t.Errorf("CloseAllNow took %v", d)
	}
	h.waitMastersGone()
	if _, err := os.Lstat(m.Dir()); !os.IsNotExist(err) {
		t.Errorf("control directory survived CloseAllNow: %v", err)
	}
	if err := m.Close(context.Background()); err != nil {
		t.Errorf("Close after CloseAllNow: %v", err)
	}
	live.Lock()
	_, still := live.set[m]
	live.Unlock()
	if still {
		t.Error("closed master still registered")
	}
}

// TestCloseAllNowIsBounded: a master that never answers -O exit cannot
// hold a dying process for longer than the timeout.
func TestCloseAllNowIsBounded(t *testing.T) {
	dir := shortTempDir(t)
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	h, _ := newScriptedHarness(t, "")
	sock := filepath.Join(dir, "m")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	// Accepts and never speaks: -O exit hangs in the hello exchange.
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close()
		}
	}()
	m := &Master{cfg: h.config(), dir: dir, sock: sock, gate: newGate(1)}
	register(m)
	defer unregister(m)
	start := time.Now()
	CloseAllNow(300 * time.Millisecond)
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("CloseAllNow with a hung master took %v", d)
	}
}

func TestProbe(t *testing.T) {
	h, _ := newScriptedHarness(t, "")
	s, err := Probe(context.Background(), h.config())
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if s.UserMaster() || s.HasConnectTimeout() || s.ControlMaster != "false" {
		t.Errorf("default settings = %+v", s)
	}
	if inv := h.invocations(); len(inv) != 1 || strings.Join(inv[0].Args, " ") != "-6 -p 2222 -G u@h" {
		t.Errorf("probe argv = %v", inv)
	}

	h2, _ := newScriptedHarness(t, "", mockexec.EnvSSHConfigDump+"=controlmaster auto\ncontrolpath /home/u/.ssh/cm-%C\nconnecttimeout 5\n")
	s, err = Probe(context.Background(), h2.config())
	if err != nil || !s.UserMaster() || !s.HasConnectTimeout() {
		t.Errorf("user settings = %+v, %v", s, err)
	}

	h3, _ := newScriptedHarness(t, "", mockexec.EnvSSHConfigDumpFail+"=1")
	if _, err := Probe(context.Background(), h3.config()); err == nil || !strings.Contains(err.Error(), "illegal option") {
		t.Errorf("Probe with a failing -G = %v, want the ssh diagnostic", err)
	}
	h4, _ := newScriptedHarness(t, "", mockexec.EnvSSHConfigDump+"=usage: dbclient\n")
	if _, err := Probe(context.Background(), h4.config()); err == nil {
		t.Error("Probe accepted output without controlmaster")
	}
}

// staleSocket creates a socket file nobody listens on, like the one a
// SIGKILLed master leaves.
func staleSocket(t *testing.T, path string) {
	t.Helper()
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	ln.SetUnlinkOnClose(false)
	_ = ln.Close()
}

func mkControlDir(t *testing.T, base, name string, mode os.FileMode) string {
	t.Helper()
	dir := filepath.Join(base, name)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, mode); err != nil {
		t.Fatal(err)
	}
	return dir
}

// TestSweepStale removes only abandoned catsync control directories.
func TestSweepStale(t *testing.T) {
	h, _ := newScriptedHarness(t, "")
	base := shortTempDir(t)
	deadSock := mkControlDir(t, base, "catsync-dead", 0o700)
	staleSocket(t, filepath.Join(deadSock, "m"))
	_ = os.WriteFile(filepath.Join(deadSock, "master.log"), nil, 0o600)

	oldNoSock := mkControlDir(t, base, "catsync-old", 0o700)
	_ = os.WriteFile(filepath.Join(oldNoSock, "master.log"), nil, 0o600)
	past := time.Now().Add(-2 * staleAge)
	if err := os.Chtimes(oldNoSock, past, past); err != nil {
		t.Fatal(err)
	}
	// Still authenticating: no socket yet, and recent.
	young := mkControlDir(t, base, "catsync-young", 0o700)
	// Foreign content, wrong mode, wrong name: never touched.
	foreign := mkControlDir(t, base, "catsync-foreign", 0o700)
	staleSocket(t, filepath.Join(foreign, "m"))
	_ = os.WriteFile(filepath.Join(foreign, "notes.txt"), nil, 0o600)
	open := mkControlDir(t, base, "catsync-open", 0o700)
	staleSocket(t, filepath.Join(open, "m"))
	if err := os.Chmod(open, 0o755); err != nil {
		t.Fatal(err)
	}
	other := mkControlDir(t, base, "other-dead", 0o700)
	staleSocket(t, filepath.Join(other, "m"))

	// A live master in the same base survives the sweep.
	cfg := h.config()
	cfg.BaseDir = base
	m, err := Start(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(context.Background())
	sweepStale(base)

	for _, gone := range []string{deadSock, oldNoSock} {
		if _, err := os.Lstat(gone); !os.IsNotExist(err) {
			t.Errorf("%s survived the sweep: %v", gone, err)
		}
	}
	for _, kept := range []string{young, foreign, open, other, m.Dir()} {
		if _, err := os.Lstat(kept); err != nil {
			t.Errorf("%s was removed: %v", kept, err)
		}
	}
	if !m.Usable() || probeSocket(m.SocketPath()) != probeAlive {
		t.Error("the sweep disturbed a live master")
	}
}

// TestVerifyControlDirRejects: a directory that is not private (group or
// world access) or is a symlink is rejected and removed.
func TestVerifyControlDirRejects(t *testing.T) {
	base := t.TempDir()
	loose := mkControlDir(t, base, "catsync-loose", 0o755)
	if _, err := verifyControlDir(loose); err == nil {
		t.Error("a 0755 control directory was accepted")
	}
	if _, err := os.Lstat(loose); !os.IsNotExist(err) {
		t.Error("rejected directory not removed")
	}
	target := mkControlDir(t, base, "target", 0o700)
	link := filepath.Join(base, "catsync-link")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if _, err := verifyControlDir(link); err == nil {
		t.Error("a symlinked control directory was accepted")
	}
	if _, err := os.Stat(target); err != nil {
		t.Errorf("symlink target was removed: %v", err)
	}
	good := mkControlDir(t, base, "catsync-good", 0o700)
	if _, err := verifyControlDir(good); err != nil {
		t.Errorf("a private directory was rejected: %v", err)
	}
	if _, err := checkControlDir("", os.ErrPermission); err == nil {
		t.Error("a MkdirTemp failure was not reported")
	}
}
