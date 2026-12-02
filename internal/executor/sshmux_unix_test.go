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
	m := &muxEnv{t: t, base: t.TempDir(), pidDir: t.TempDir()}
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
	master, exit, sftp, aux []mockexec.Invocation
}

func classifySSH(invs []mockexec.Invocation) sshKinds {
	var k sshKinds
	for _, inv := range toolInvocations(invs, "ssh") {
		joined := strings.Join(inv.Args, "\x00")
		switch {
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
		"-o", "ControlPersist=600", "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3", "-N", "-f", "u@h"}
	if !reflect.DeepEqual(k.master[0].Args, wantMaster) {
		t.Errorf("master argv = %v\nwant %v", k.master[0].Args, wantMaster)
	}
	wantExit := []string{"-6", "-p", "2222", "-o", "ControlPath=" + sock, "-O", "exit", "u@h"}
	if !reflect.DeepEqual(k.exit[0].Args, wantExit) {
		t.Errorf("exit argv = %v\nwant %v", k.exit[0].Args, wantExit)
	}
	ssh := toolInvocations(invs, "ssh")
	if !reflect.DeepEqual(ssh[0].Args, wantMaster) || !reflect.DeepEqual(ssh[len(ssh)-1].Args, wantExit) {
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
	wantSFTP := []string{"-6", "-p", "2222", "-o", "ControlMaster=no", "-o", "ControlPath=none", "-T", "-s", "u@h", "sftp"}
	for _, inv := range k.sftp {
		if !reflect.DeepEqual(inv.Args, wantSFTP) {
			t.Errorf("SFTP stream argv = %v\nwant %v", inv.Args, wantSFTP)
		}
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
