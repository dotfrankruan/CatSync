//go:build unix

package executor

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/state"
	"github.com/dotfrankruan/CatSync/internal/testutil/mockexec"
)

// muxEnv isolates one test's multiplexing artifacts: the control directory
// parent (so cleanup is observable) and the emulated masters' PID files (so
// a leaked background master is detectable).
type muxEnv struct {
	t      *testing.T
	base   string
	pidDir string
}

func newMuxEnv(t *testing.T) *muxEnv {
	t.Helper()
	m := &muxEnv{t: t, base: shortTempDir(t), pidDir: t.TempDir()}
	old := sshMuxBaseDir
	sshMuxBaseDir = m.base
	t.Cleanup(func() {
		sshMuxBaseDir = old
		for _, pid := range m.masterPIDs() {
			if p, err := os.FindProcess(pid); err == nil {
				_ = p.Kill()
			}
		}
	})
	return m
}

// shortTempDir returns a fresh private directory under /tmp, removed when
// the test ends, for the control directories. t.TempDir() lives under
// TMPDIR, which on macOS (/var/folders/.../T/TestName.../NNN) is deep
// enough that sshmux refuses the control socket path as too long, and the
// run would quietly proceed without a master.
func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "cset-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func (m *muxEnv) env() string { return mockexec.EnvMuxPidDir + "=" + m.pidDir }

func (m *muxEnv) masterPIDs() []int {
	files, _ := filepath.Glob(filepath.Join(m.pidDir, "master-*.pid"))
	var pids []int
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			continue
		}
		if pid, err := strconv.Atoi(string(b)); err == nil {
			pids = append(pids, pid)
		}
	}
	return pids
}

// assertCleanedUp proves the control directory is gone and no emulated
// background master survives.
func (m *muxEnv) assertCleanedUp() {
	m.t.Helper()
	ents, err := os.ReadDir(m.base)
	if err != nil {
		m.t.Fatal(err)
	}
	if len(ents) != 0 {
		m.t.Errorf("control directory left behind under %s: %v", m.base, ents)
	}
	deadline := time.Now().Add(5 * time.Second)
	for _, pid := range m.masterPIDs() {
		for mockexec.ProcessAlive(pid) == nil {
			if time.Now().After(deadline) {
				m.t.Fatalf("multiplexing master %d leaked", pid)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

type sshKinds struct {
	probe, master, exit, sftp, aux []mockexec.Invocation
}

func classifySSH(invs []mockexec.Invocation) sshKinds {
	var k sshKinds
	for _, inv := range toolInvocations(invs, "ssh") {
		joined := "\x00" + strings.Join(inv.Args, "\x00")
		switch {
		case strings.Contains(joined, "\x00-G\x00"):
			k.probe = append(k.probe, inv)
		case strings.Contains(joined, "ControlMaster=yes"):
			k.master = append(k.master, inv)
		case strings.Contains(joined, "\x00-O\x00"):
			k.exit = append(k.exit, inv)
		case strings.Contains(joined, "\x00-s\x00"):
			k.sftp = append(k.sftp, inv)
		default:
			k.aux = append(k.aux, inv)
		}
	}
	return k
}

// controlPathOf returns the ControlPath of a master start argv.
func controlPathOf(t *testing.T, inv mockexec.Invocation) string {
	t.Helper()
	for _, a := range inv.Args {
		if p, ok := strings.CutPrefix(a, "ControlPath="); ok {
			return p
		}
	}
	t.Fatalf("no ControlPath in %v", inv.Args)
	return ""
}

func rsyncTransport(t *testing.T, inv mockexec.Invocation) string {
	t.Helper()
	for i, a := range inv.Args {
		if a == "-e" && i+1 < len(inv.Args) {
			return inv.Args[i+1]
		}
	}
	t.Fatalf("rsync argv has no -e: %v", inv.Args)
	return ""
}

// TestSSHMuxNativeCommandShapes pins the exact argv of every ssh process in
// a native large-file upload with --ssh-mux auto, IPv6, and a custom port:
// one master, auxiliary commands through it, SFTP streams opted out, and
// -O exit at the end.
func TestSSHMuxNativeCommandShapes(t *testing.T) {
	if !mockexec.SFTPServerAvailable() {
		t.Skip("real sftp-server is unavailable")
	}
	mux := newMuxEnv(t)
	h := newHarness(t)
	h.writeSrc("huge.bin", 4096)
	h.writeSrc("sub/big.bin", 3000)
	post := h.writeManifest("post", manifestContent(h.newFileRecord("huge.bin")+h.newFileRecord("sub/big.bin")))
	h.scriptSSHFreshDest(post)
	cfg := h.configNative()
	cfg.Env = h.nativeEnv(mux.env())
	cfg.Backend = state.BackendMSCP
	cfg.IPv6 = true
	cfg.Port = 2222
	cfg.SSHMux = "auto"

	if _, err := Sync(context.Background(), cfg); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	invs := h.invocations()
	k := classifySSH(invs)
	if len(k.master) != 1 || len(k.exit) != 1 {
		t.Fatalf("master starts = %d, -O exit = %d; want 1 each", len(k.master), len(k.exit))
	}
	sock := controlPathOf(t, k.master[0])
	if filepath.Dir(filepath.Dir(sock)) != mux.base {
		t.Errorf("control socket %q is not inside a private directory under %q", sock, mux.base)
	}
	wantMaster := []string{"-6", "-p", "2222", "-o", "ControlMaster=yes", "-o", "ControlPath=" + sock,
		"-o", "ControlPersist=60", "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3", "-o", "ConnectTimeout=30", "-N", "-f", "u@h"}
	if !reflect.DeepEqual(k.master[0].Args, wantMaster) {
		t.Errorf("master argv = %v\nwant %v", k.master[0].Args, wantMaster)
	}
	wantExit := []string{"-6", "-p", "2222", "-o", "ControlPath=" + sock, "-O", "exit", "u@h"}
	if !reflect.DeepEqual(k.exit[0].Args, wantExit) {
		t.Errorf("exit argv = %v\nwant %v", k.exit[0].Args, wantExit)
	}
	ssh := toolInvocations(invs, "ssh")
	wantProbe := []string{"-6", "-p", "2222", "-G", "u@h"}
	if !reflect.DeepEqual(ssh[0].Args, wantProbe) {
		t.Errorf("first ssh argv = %v, want the ssh -G probe %v", ssh[0].Args, wantProbe)
	}
	if !reflect.DeepEqual(ssh[1].Args, wantMaster) || !reflect.DeepEqual(ssh[len(ssh)-1].Args, wantExit) {
		t.Error("the master must start before every other ssh command and exit after all of them")
	}
	wantAuxPrefix := []string{"-6", "-p", "2222", "-o", "ControlMaster=no", "-o", "ControlPath=" + sock}
	var sawManifest, sawTouch, sawMkdirOrRoot bool
	for _, inv := range k.aux {
		if len(inv.Args) < len(wantAuxPrefix)+2 || !reflect.DeepEqual(inv.Args[:len(wantAuxPrefix)], wantAuxPrefix) {
			t.Errorf("auxiliary argv %v does not start with %v", inv.Args, wantAuxPrefix)
			continue
		}
		rest := strings.Join(inv.Args[len(wantAuxPrefix):], " ")
		sawManifest = sawManifest || strings.Contains(rest, "find ")
		sawTouch = sawTouch || strings.Contains(rest, "touch -m -d @")
		sawMkdirOrRoot = sawMkdirOrRoot || strings.Contains(rest, "mkdir -p")
	}
	if !sawManifest || !sawTouch || !sawMkdirOrRoot {
		t.Errorf("auxiliary commands seen: manifest=%v touch=%v mkdir=%v; want all", sawManifest, sawTouch, sawMkdirOrRoot)
	}
	if len(k.sftp) == 0 {
		t.Fatal("no SFTP data sessions")
	}
	// The session pool dials its first session exactly like a normal ssh
	// and every later one (the BatchMode probe and the background ramp)
	// with -o BatchMode=yes. Both kinds must keep the multiplexing opt-out:
	// a probe that went through the master would log in trivially and say
	// nothing about the logins the data streams make themselves.
	wantSFTP := []string{"-6", "-p", "2222", "-o", "ControlMaster=no", "-o", "ControlPath=none", "-T", "-s", "u@h", "sftp"}
	wantBatchSFTP := []string{"-6", "-p", "2222", "-o", "ControlMaster=no", "-o", "ControlPath=none", "-o", "BatchMode=yes", "-T", "-s", "u@h", "sftp"}
	var batch int
	for i, inv := range k.sftp {
		switch {
		case reflect.DeepEqual(inv.Args, wantSFTP):
		case i > 0 && reflect.DeepEqual(inv.Args, wantBatchSFTP):
			batch++
		default:
			t.Errorf("SFTP stream argv %d = %v\nwant %v or (after the first) %v", i, inv.Args, wantSFTP, wantBatchSFTP)
		}
	}
	if batch == 0 {
		t.Errorf("no BatchMode SFTP dial (the pool's probe) among %d sessions", len(k.sftp))
	}
	mux.assertCleanedUp()
}

// rsyncMuxRun runs a one-file rsync-backend upload with the given mode and
// rsync script, returning the run error and the recorded invocations.
func rsyncMuxRun(t *testing.T, mux *muxEnv, mode, rsyncScript string, extraEnv ...string) (*harness, *state.Run, *bytes.Buffer, error) {
	t.Helper()
	h := newHarness(t)
	h.writeSrc("small.txt", 10)
	post := h.writeManifest("post", manifestContent(h.newFileRecord("small.txt")))
	h.scriptSSHFreshDest(post)
	h.writeScript("rsync", rsyncScript)
	cfg := h.config()
	cfg.Env = append(append(cfg.Env, mux.env()), extraEnv...)
	cfg.Backend = state.BackendRsync
	cfg.SSHMux = mode
	var stderr bytes.Buffer
	cfg.Stderr = &stderr
	run, err := Sync(context.Background(), cfg)
	return h, run, &stderr, err
}

func TestSSHMuxRsyncStreamOptsOut(t *testing.T) {
	mux := newMuxEnv(t)
	h, _, _, err := rsyncMuxRun(t, mux, "auto", "exit=0")
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	invs := h.invocations()
	rs := toolInvocations(invs, "rsync")
	if len(rs) != 1 {
		t.Fatalf("rsync invocations = %d, want 1", len(rs))
	}
	if got, want := rsyncTransport(t, rs[0]), h.progs["ssh"]+" -o ControlMaster=no -o ControlPath=none"; got != want {
		t.Errorf("rsync -e = %q, want %q", got, want)
	}
	k := classifySSH(invs)
	if len(k.master) != 1 || len(k.exit) != 1 {
		t.Fatalf("master starts = %d, -O exit = %d; want 1 each", len(k.master), len(k.exit))
	}
	sock := controlPathOf(t, k.master[0])
	if len(k.aux) == 0 {
		t.Fatal("no auxiliary ssh commands")
	}
	for _, inv := range k.aux {
		want := []string{"-o", "ControlMaster=no", "-o", "ControlPath=" + sock, "u@h"}
		if len(inv.Args) != len(want)+1 || !reflect.DeepEqual(inv.Args[:len(want)], want) {
			t.Errorf("auxiliary argv = %v, want %v plus the remote script", inv.Args, want)
		}
	}
	mux.assertCleanedUp()
}

func TestSSHMuxOffAddsNoOptions(t *testing.T) {
	for _, mode := range []string{"off", ""} {
		t.Run("mode="+mode, func(t *testing.T) {
			mux := newMuxEnv(t)
			h, _, _, err := rsyncMuxRun(t, mux, mode, "exit=0")
			if err != nil {
				t.Fatalf("Sync: %v", err)
			}
			invs := h.invocations()
			for _, inv := range invs {
				for _, a := range inv.Args {
					if strings.Contains(a, "Control") {
						t.Errorf("%s argv carries a multiplexing option with --ssh-mux %q: %v", inv.Tool, mode, inv.Args)
					}
				}
			}
			if got, want := rsyncTransport(t, toolInvocations(invs, "rsync")[0]), h.progs["ssh"]; got != want {
				t.Errorf("rsync -e = %q, want %q", got, want)
			}
			if len(mux.masterPIDs()) != 0 {
				t.Error("a master started with multiplexing off")
			}
			mux.assertCleanedUp()
		})
	}
}

// TestSSHMuxMasterFailureFallsBack: a master that cannot start only warns;
// auxiliary commands connect directly and data streams still opt out.
func TestSSHMuxMasterFailureFallsBack(t *testing.T) {
	mux := newMuxEnv(t)
	h, run, stderr, err := rsyncMuxRun(t, mux, "auto", "exit=0", mockexec.EnvMuxFail+"=1")
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if run.Status != state.StatusCompleted {
		t.Errorf("run status = %s, want completed", run.Status)
	}
	if !strings.Contains(stderr.String(), "ssh connection sharing is unavailable") {
		t.Errorf("stderr lacks the fallback warning:\n%s", stderr.String())
	}
	k := classifySSH(h.invocations())
	if len(k.exit) != 0 {
		t.Errorf("-O exit sent for a master that never started: %v", k.exit)
	}
	for _, inv := range k.aux {
		if inv.Args[0] != "u@h" {
			t.Errorf("auxiliary argv after master failure = %v, want a direct connection", inv.Args)
		}
	}
	if got, want := rsyncTransport(t, toolInvocations(h.invocations(), "rsync")[0]), h.progs["ssh"]+" -o ControlMaster=no -o ControlPath=none"; got != want {
		t.Errorf("rsync -e = %q, want %q", got, want)
	}
	mux.assertCleanedUp()
}

func TestSSHMuxCleanupOnError(t *testing.T) {
	mux := newMuxEnv(t)
	h, _, _, err := rsyncMuxRun(t, mux, "auto", "exit=23")
	if err == nil {
		t.Fatal("Sync with failing rsync = nil, want an error")
	}
	if k := classifySSH(h.invocations()); len(k.master) != 1 || len(k.exit) != 1 {
		t.Errorf("master starts = %d, -O exit = %d; want 1 each", len(k.master), len(k.exit))
	}
	mux.assertCleanedUp()
}

// TestSSHMuxCleanupOnCancel interrupts a run mid-transfer (the SIGINT path
// cancels the same context) and then resumes it: both invocations stop
// their master and remove their control directory.
func TestSSHMuxCleanupOnCancel(t *testing.T) {
	mux := newMuxEnv(t)
	h := newHarness(t)
	h.writeSrc("small.txt", 10)
	post := h.writeManifest("post", manifestContent(h.newFileRecord("small.txt")))
	h.scriptSSHFreshDest(post)
	h.writeScript("rsync", "nth=1\nsleep_ms=30000\n---\nexit=0\n")
	cfg := h.config()
	cfg.Env = append(cfg.Env, mux.env())
	cfg.Backend = state.BackendRsync
	cfg.SSHMux = "auto"

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			invs, _ := mockexec.ReadInvocations(h.logPath)
			if len(toolInvocations(invs, "rsync")) > 0 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
	}()
	run, err := Sync(ctx, cfg)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Sync = %v, want context.Canceled", err)
	}
	if k := classifySSH(h.invocations()); len(k.master) != 1 || len(k.exit) != 1 {
		t.Errorf("after cancel: master starts = %d, -O exit = %d; want 1 each", len(k.master), len(k.exit))
	}
	mux.assertCleanedUp()

	h.resetScriptCounters("ssh")
	run2, err := Resume(context.Background(), Config{StateDir: h.stateDir, Programs: cfg.Programs, Env: cfg.Env, SSHMux: "auto"}, run.ID)
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if run2.Status != state.StatusCompleted {
		t.Errorf("resumed run = %s (%q), want completed", run2.Status, run2.Error)
	}
	k := classifySSH(h.invocations())
	if len(k.master) != 2 || len(k.exit) != 2 {
		t.Errorf("after resume: master starts = %d, -O exit = %d; want 2 each", len(k.master), len(k.exit))
	}
	rs := toolInvocations(h.invocations(), "rsync")
	if got, want := rsyncTransport(t, rs[len(rs)-1]), h.progs["ssh"]+" -o ControlMaster=no -o ControlPath=none"; got != want {
		t.Errorf("resumed rsync -e = %q, want %q", got, want)
	}
	mux.assertCleanedUp()
}

// TestSSHMuxPlanStartsNoMaster: plan runs a single manifest command, so a
// master would only add processes.
func TestSSHMuxPlanStartsNoMaster(t *testing.T) {
	mux := newMuxEnv(t)
	h := newHarness(t)
	h.writeSrc("small.txt", 10)
	h.writeScript("ssh", "match=if [ -d\nexit=42\n")
	cfg := h.config()
	cfg.Env = append(cfg.Env, mux.env())
	cfg.SSHMux = "auto"
	if _, err := Plan(context.Background(), cfg); err != nil {
		t.Fatalf("Plan: %v", err)
	}
	for _, inv := range toolInvocations(h.invocations(), "ssh") {
		for _, a := range inv.Args {
			if strings.Contains(a, "Control") {
				t.Errorf("plan ssh argv carries multiplexing options: %v", inv.Args)
			}
		}
	}
	mux.assertCleanedUp()
}

func TestSSHMuxInvalidMode(t *testing.T) {
	h := newHarness(t)
	h.writeSrc("small.txt", 10)
	cfg := h.config()
	cfg.SSHMux = "yes"
	if _, err := Sync(context.Background(), cfg); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("Sync with --ssh-mux yes = %v, want ErrInvalidConfig", err)
	}
	if _, err := Resume(context.Background(), Config{StateDir: h.stateDir, SSHMux: "yes"}, ""); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("Resume with --ssh-mux yes = %v, want ErrInvalidConfig", err)
	}
}

// muxStats reads the emulated master's event log: sessions opened (with
// the number open at that moment), refusals, and OpenSSH-style direct
// fallbacks after a refusal.
func muxStats(t *testing.T, path string) (opens []int, refused, fellBack int) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(b), "\n") {
		switch {
		case strings.HasPrefix(line, "open "):
			n, _ := strconv.Atoi(strings.TrimPrefix(line, "open "))
			opens = append(opens, n)
		case line == "refused":
			refused++
		case line == "direct-after-refusal":
			fellBack++
		}
	}
	return opens, refused, fellBack
}

// maxSessionsRun uploads eight small files over native SFTP with --jobs 4
// against an emulated sshd MaxSessions 2. Each publish runs touch through
// the master; the mock holds every mux session open for a while so the
// four jobs overlap.
func maxSessionsRun(t *testing.T, extraEnv ...string) (*harness, *state.Run, string, string, error) {
	t.Helper()
	if !mockexec.SFTPServerAvailable() {
		t.Skip("real sftp-server is unavailable")
	}
	mux := newMuxEnv(t)
	h := newHarness(t)
	var recs []string
	for i := 0; i < 8; i++ {
		rel := "f" + strconv.Itoa(i) + ".txt"
		h.writeSrc(rel, 100+i)
		recs = append(recs, h.newFileRecord(rel))
	}
	post := h.writeManifest("post", manifestContent(recs...))
	h.scriptSSHFreshDest(post)
	stats := filepath.Join(t.TempDir(), "mux-stats")
	cfg := noRsyncConfig(h)
	cfg.Jobs = 4
	cfg.SSHMux = "auto"
	cfg.Env = h.nativeEnv(append([]string{mux.env(), mockexec.EnvMuxStats + "=" + stats,
		mockexec.EnvMuxMaxSessions + "=2", mockexec.EnvMuxHoldMS + "=150"}, extraEnv...)...)
	var stderr bytes.Buffer
	cfg.Stderr = &stderr
	run, err := Sync(context.Background(), cfg)
	mux.assertCleanedUp()
	return h, run, stats, stderr.String(), err
}

func assertCompleted(t *testing.T, h *harness, run *state.Run, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if run.Status != state.StatusCompleted {
		t.Fatalf("run = %s (%q), want completed", run.Status, run.Error)
	}
	for _, task := range run.Tasks {
		if task.Status != state.StatusCompleted {
			t.Errorf("task %s = %s (%q)", task.Path, task.Status, task.Error)
		}
		if _, err := os.Stat(filepath.Join(h.remoteDir, task.Path)); err != nil {
			t.Errorf("%s not published: %v", task.Path, err)
		}
	}
}

// TestSSHMuxMaxSessionsDefaultCap: MaxSessions 2, --jobs 4, default cap:
// the master never has more than two sessions open, nothing is refused,
// and every touch still goes through it.
func TestSSHMuxMaxSessionsDefaultCap(t *testing.T) {
	h, run, stats, stderr, err := maxSessionsRun(t)
	assertCompleted(t, h, run, err)
	opens, refused, _ := muxStats(t, stats)
	if refused != 0 {
		t.Errorf("refused sessions = %d, want 0", refused)
	}
	if len(opens) < 8 {
		t.Errorf("mux sessions = %d, want at least one per published file", len(opens))
	}
	for _, n := range opens {
		if n > 2 {
			t.Errorf("%d sessions open at once on the master, over MaxSessions 2", n)
		}
	}
	if strings.Contains(stderr, "connection sharing stopped") {
		t.Errorf("master abandoned:\n%s", stderr)
	}
}

// TestSSHMuxMaxSessionsFallback: the same run with the cap raised to four
// and a mux client whose refusal is fatal (exit 255). Refused sessions are
// retried over a direct connection, the transfer completes, and the
// refusal never reaches stderr.
func TestSSHMuxMaxSessionsFallback(t *testing.T) {
	old := sshMuxMaxClients
	sshMuxMaxClients = 4
	t.Cleanup(func() { sshMuxMaxClients = old })
	h, run, stats, stderr, err := maxSessionsRun(t, mockexec.EnvMuxRefuseFatal+"=1")
	assertCompleted(t, h, run, err)
	_, refused, _ := muxStats(t, stats)
	if refused == 0 {
		t.Fatal("no session was refused; the fallback was not exercised")
	}
	direct := 0
	for _, inv := range classifySSH(h.invocations()).aux {
		for _, a := range inv.Args {
			if a == "ControlPath=none" {
				direct++
			}
		}
	}
	if direct < refused {
		t.Errorf("direct retries = %d, want at least one per refusal (%d)", direct, refused)
	}
	if strings.Contains(stderr, "mux_client") || strings.Contains(stderr, "Session open refused") {
		t.Errorf("mux diagnostics reached stderr:\n%s", stderr)
	}
}

// TestSSHMuxMaxSessionsOneOpenSSHFallback: MaxSessions 1 with OpenSSH's own
// fallback after a refusal: the run completes with clean stderr and the
// cap drops to one instead of abandoning the master.
func TestSSHMuxMaxSessionsOneOpenSSHFallback(t *testing.T) {
	h, run, stats, stderr, err := maxSessionsRun(t, mockexec.EnvMuxMaxSessions+"=1")
	assertCompleted(t, h, run, err)
	opens, refused, fellBack := muxStats(t, stats)
	if refused != fellBack {
		t.Errorf("refused = %d, OpenSSH fallbacks = %d; want equal", refused, fellBack)
	}
	if refused > 2 {
		t.Errorf("refused = %d; the cap should drop to one after the first refusals", refused)
	}
	for _, n := range opens {
		if n > 1 {
			t.Errorf("%d sessions open at once, over MaxSessions 1", n)
		}
	}
	if strings.Contains(stderr, "mux_client") || strings.Contains(stderr, "connection sharing stopped") {
		t.Errorf("stderr:\n%s", stderr)
	}
}

// muxProbeRun is rsyncMuxRun with an ssh -G output override.
func muxProbeRun(t *testing.T, mux *muxEnv, extraEnv ...string) (*harness, *bytes.Buffer, error) {
	t.Helper()
	h, _, stderr, err := rsyncMuxRun(t, mux, "auto", "exit=0", extraEnv...)
	return h, stderr, err
}

func assertNoMuxOptions(t *testing.T, h *harness) {
	t.Helper()
	for _, inv := range h.invocations() {
		for _, a := range inv.Args {
			if strings.Contains(a, "ControlMaster=") || strings.Contains(a, "ControlPath=") {
				t.Errorf("%s argv carries a multiplexing option: %v", inv.Tool, inv.Args)
			}
		}
	}
	if got, want := rsyncTransport(t, toolInvocations(h.invocations(), "rsync")[0]), h.progs["ssh"]; got != want {
		t.Errorf("rsync -e = %q, want %q", got, want)
	}
}

// TestSSHMuxHonorsUserControlMaster: ssh_config gives the host a
// ControlPath, so auto mode keeps the user's own connection sharing: no
// private master, no opt-out on data streams, and one notice before the
// transfer that names the path and --ssh-mux off.
func TestSSHMuxHonorsUserControlMaster(t *testing.T) {
	mux := newMuxEnv(t)
	h, stderr, err := muxProbeRun(t, mux, mockexec.EnvSSHConfigDump+"=controlmaster auto\ncontrolpath /home/u/.ssh/cm-abc\ncontrolpersist 300\nconnecttimeout none\n")
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	assertNoMuxOptions(t, h)
	if len(mux.masterPIDs()) != 0 {
		t.Error("a private master started although ssh_config has its own")
	}
	msg := stderr.String()
	if strings.Count(msg, "ControlPath /home/u/.ssh/cm-abc") != 1 || !strings.Contains(msg, "--ssh-mux off") {
		t.Errorf("want exactly one notice naming the ControlPath and --ssh-mux off:\n%s", msg)
	}
	if k := classifySSH(h.invocations()); len(k.probe) != 1 {
		t.Errorf("ssh -G probes = %d, want 1", len(k.probe))
	}
}

// TestSSHMuxProbeFailureIsHarmless: an ssh that cannot print its
// configuration gets no multiplexing options at all, and the run succeeds.
func TestSSHMuxProbeFailureIsHarmless(t *testing.T) {
	mux := newMuxEnv(t)
	h, stderr, err := muxProbeRun(t, mux, mockexec.EnvSSHConfigDumpFail+"=1")
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	assertNoMuxOptions(t, h)
	if !strings.Contains(stderr.String(), "ssh connection sharing is off for this run") {
		t.Errorf("stderr lacks the notice:\n%s", stderr.String())
	}
	mux.assertCleanedUp()
}

// TestSSHMuxKeepsUserConnectTimeout: ConnectTimeout is added to the master
// only when ssh_config sets none.
func TestSSHMuxKeepsUserConnectTimeout(t *testing.T) {
	mux := newMuxEnv(t)
	h, _, err := muxProbeRun(t, mux, mockexec.EnvSSHConfigDump+"=controlmaster false\nconnecttimeout 7\n")
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	k := classifySSH(h.invocations())
	if len(k.master) != 1 {
		t.Fatalf("master starts = %d, want 1", len(k.master))
	}
	for _, a := range k.master[0].Args {
		if strings.HasPrefix(a, "ConnectTimeout=") {
			t.Errorf("master argv overrides the user's ConnectTimeout: %v", k.master[0].Args)
		}
	}
	for _, inv := range append(k.aux, k.exit...) {
		for _, a := range inv.Args {
			if strings.HasPrefix(a, "ConnectTimeout=") {
				t.Errorf("ConnectTimeout leaked beyond the master: %v", inv.Args)
			}
		}
	}
	mux.assertCleanedUp()
}

// TestSSHMuxDryRunStartsNoMaster: sync --dry-run, like plan, never starts a
// master or adds multiplexing options.
func TestSSHMuxDryRunStartsNoMaster(t *testing.T) {
	mux := newMuxEnv(t)
	h := newHarness(t)
	h.writeSrc("small.txt", 10)
	h.writeScript("ssh", "match=if [ -d\nexit=42\n")
	h.writeScript("rsync", "exit=0")
	cfg := h.config()
	cfg.Env = append(cfg.Env, mux.env())
	cfg.SSHMux = "auto"
	cfg.DryRun = true
	cfg.Mirror = true
	if _, err := Sync(context.Background(), cfg); err != nil {
		t.Fatalf("Sync --dry-run: %v", err)
	}
	for _, inv := range h.invocations() {
		for _, a := range inv.Args {
			if strings.Contains(a, "Control") || a == "-G" {
				t.Errorf("dry run %s argv carries multiplexing: %v", inv.Tool, inv.Args)
			}
		}
	}
	if len(mux.masterPIDs()) != 0 {
		t.Error("a dry run started a master")
	}
	mux.assertCleanedUp()
}

// TestSSHMuxOffNativeSFTP: --ssh-mux off on the native SFTP path adds no
// multiplexing option to any ssh command, starts no master, and does not
// run ssh -G.
func TestSSHMuxOffNativeSFTP(t *testing.T) {
	if !mockexec.SFTPServerAvailable() {
		t.Skip("real sftp-server is unavailable")
	}
	mux := newMuxEnv(t)
	h := newHarness(t)
	h.writeSrc("huge.bin", 4096)
	h.writeSrc("a.txt", 10)
	post := h.writeManifest("post", manifestContent(h.newFileRecord("huge.bin"), h.newFileRecord("a.txt")))
	h.scriptSSHFreshDest(post)
	cfg := noRsyncConfig(h)
	cfg.Env = h.nativeEnv(mux.env())
	cfg.SSHMux = "off"
	run, err := Sync(context.Background(), cfg)
	assertCompleted(t, h, run, err)
	k := classifySSH(h.invocations())
	if len(k.sftp) == 0 {
		t.Fatal("no SFTP sessions")
	}
	if len(k.probe) != 0 || len(k.master) != 0 || len(k.exit) != 0 {
		t.Errorf("probe/master/exit = %d/%d/%d with --ssh-mux off", len(k.probe), len(k.master), len(k.exit))
	}
	for _, inv := range toolInvocations(h.invocations(), "ssh") {
		for _, a := range inv.Args {
			if strings.Contains(a, "Control") {
				t.Errorf("ssh argv carries a multiplexing option with --ssh-mux off: %v", inv.Args)
			}
		}
	}
	mux.assertCleanedUp()
}

// TestSSHMuxUserMasterNativeSFTPBatchMode: when ssh -G shows the user's own
// ControlPath, auto mode switches to off. The session pool's BatchMode probe
// and background dials then carry only -o BatchMode=yes, with no
// ControlMaster/ControlPath option, so they go through the user's master
// exactly as ssh_config says, like the first session.
func TestSSHMuxUserMasterNativeSFTPBatchMode(t *testing.T) {
	if !mockexec.SFTPServerAvailable() {
		t.Skip("real sftp-server is unavailable")
	}
	mux := newMuxEnv(t)
	h := newHarness(t)
	h.writeSrc("huge.bin", 4096)
	h.writeSrc("sub/big.bin", 3000)
	post := h.writeManifest("post", manifestContent(h.newFileRecord("huge.bin")+h.newFileRecord("sub/big.bin")))
	h.scriptSSHFreshDest(post)
	cfg := h.configNative()
	cfg.Env = h.nativeEnv(mux.env(), mockexec.EnvSSHConfigDump+"=controlmaster auto\ncontrolpath /home/u/.ssh/cm-abc\nconnecttimeout none\n")
	cfg.Backend = state.BackendMSCP
	cfg.SSHMux = "auto"
	if _, err := Sync(context.Background(), cfg); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	k := classifySSH(h.invocations())
	if len(k.probe) != 1 || len(k.master) != 0 || len(k.exit) != 0 {
		t.Errorf("probe/master/exit = %d/%d/%d, want 1/0/0", len(k.probe), len(k.master), len(k.exit))
	}
	wantSFTP := []string{"-T", "-s", "u@h", "sftp"}
	wantBatchSFTP := []string{"-o", "BatchMode=yes", "-T", "-s", "u@h", "sftp"}
	var batch int
	for i, inv := range k.sftp {
		switch {
		case reflect.DeepEqual(inv.Args, wantSFTP):
		case i > 0 && reflect.DeepEqual(inv.Args, wantBatchSFTP):
			batch++
		default:
			t.Errorf("SFTP argv %d = %v, want %v or (after the first) %v", i, inv.Args, wantSFTP, wantBatchSFTP)
		}
	}
	if batch == 0 {
		t.Error("no BatchMode SFTP dial")
	}
	for _, inv := range toolInvocations(h.invocations(), "ssh") {
		for _, a := range inv.Args {
			if strings.Contains(a, "ControlMaster=") || strings.Contains(a, "ControlPath=") {
				t.Errorf("ssh argv overrides the user's master: %v", inv.Args)
			}
		}
	}
	mux.assertCleanedUp()
}
