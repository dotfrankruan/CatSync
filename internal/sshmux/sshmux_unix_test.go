//go:build unix

package sshmux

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

	"github.com/dotfrankruan/CatSync/internal/testutil/mockexec"
)

func TestMain(m *testing.M) {
	if mockexec.HelperActive() {
		os.Exit(mockexec.RunHelper())
	}
	os.Exit(m.Run())
}

type muxHarness struct {
	t      *testing.T
	ssh    string
	log    string
	pidDir string
	base   string
	env    []string
}

func newMuxHarness(t *testing.T, extraEnv ...string) *muxHarness {
	t.Helper()
	progs, err := mockexec.LinkPrograms(t.TempDir(), "ssh")
	if err != nil {
		t.Fatal(err)
	}
	h := &muxHarness{
		t:      t,
		ssh:    progs["ssh"],
		log:    filepath.Join(t.TempDir(), "inv.jsonl"),
		pidDir: t.TempDir(),
		base:   shortTempDir(t),
	}
	h.env = append(mockexec.EnvScript(t.TempDir(), h.log), mockexec.EnvMuxPidDir+"="+h.pidDir)
	h.env = append(h.env, extraEnv...)
	t.Cleanup(h.killMasters)
	return h
}

// shortTempDir returns a fresh private directory under defaultBaseDir
// (/tmp), removed when the test ends. Control directories are created in
// it: t.TempDir() lives under TMPDIR, which on macOS
// (/var/folders/.../T/TestName.../NNN) is deep enough that the control
// socket path exceeds maxControlPath, so Start would refuse it.
func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp(defaultBaseDir(), "csmt-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func (h *muxHarness) config() Config {
	return Config{Program: h.ssh, User: "u", Host: "h", Port: 2222, IPv6: true, Env: h.env, BaseDir: h.base}
}

func (h *muxHarness) invocations() []mockexec.Invocation {
	h.t.Helper()
	invs, err := mockexec.ReadInvocations(h.log)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		h.t.Fatal(err)
	}
	return invs
}

func (h *muxHarness) masterPIDs() []int {
	matches, _ := filepath.Glob(filepath.Join(h.pidDir, "master-*.pid"))
	var pids []int
	for _, m := range matches {
		b, err := os.ReadFile(m)
		if err != nil {
			continue
		}
		if pid, err := strconv.Atoi(string(b)); err == nil {
			pids = append(pids, pid)
		}
	}
	return pids
}

// waitMastersGone proves no emulated background master survives.
func (h *muxHarness) waitMastersGone() {
	h.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for _, pid := range h.masterPIDs() {
		for mockexec.ProcessAlive(pid) == nil {
			if time.Now().After(deadline) {
				h.t.Fatalf("background master %d is still running", pid)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func (h *muxHarness) killMasters() {
	for _, pid := range h.masterPIDs() {
		if p, err := os.FindProcess(pid); err == nil {
			_ = p.Kill()
		}
	}
}

func (h *muxHarness) baseEntries() []os.DirEntry {
	h.t.Helper()
	ents, err := os.ReadDir(h.base)
	if err != nil {
		h.t.Fatal(err)
	}
	return ents
}

func TestStartAndClose(t *testing.T) {
	h := newMuxHarness(t)
	var stderr bytes.Buffer
	cfg := h.config()
	cfg.Stderr = &stderr
	m, err := Start(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	fi, err := os.Lstat(m.Dir())
	if err != nil {
		t.Fatal(err)
	}
	if !fi.IsDir() || fi.Mode().Perm() != 0o700 {
		t.Errorf("control dir mode = %v, want a 0700 directory", fi.Mode())
	}
	if filepath.Dir(m.Dir()) != h.base || !strings.HasPrefix(filepath.Base(m.Dir()), "catsync-") {
		t.Errorf("control dir %q is not a catsync- directory under %q", m.Dir(), h.base)
	}
	if m.SocketPath() != filepath.Join(m.Dir(), "m") || !isSocket(m.SocketPath()) {
		t.Errorf("control socket %q missing", m.SocketPath())
	}
	if len(h.masterPIDs()) != 1 {
		t.Fatalf("background masters = %v, want exactly one", h.masterPIDs())
	}
	if got, want := m.ClientOptions(), []string{"-o", "ControlMaster=no", "-o", "ControlPath=" + m.SocketPath()}; !reflect.DeepEqual(got, want) {
		t.Errorf("ClientOptions = %v, want %v", got, want)
	}
	if !m.Serves("u", "h") || m.Serves("u", "other") || m.Serves("", "h") {
		t.Error("Serves must match exactly the master's user@host")
	}
	if err := m.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := m.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := os.Lstat(m.Dir()); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("control dir still exists after Close: %v", err)
	}
	h.waitMastersGone()

	invs := h.invocations()
	if len(invs) != 2 {
		t.Fatalf("ssh invocations = %d, want master start and -O exit: %v", len(invs), invs)
	}
	wantStart := []string{"-6", "-p", "2222", "-o", "ControlMaster=yes", "-o", "ControlPath=" + m.SocketPath(),
		"-o", "ControlPersist=60", "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3", "-N", "-f", "u@h"}
	if !reflect.DeepEqual(invs[0].Args, wantStart) {
		t.Errorf("master argv = %v\nwant %v", invs[0].Args, wantStart)
	}
	wantExit := []string{"-6", "-p", "2222", "-o", "ControlPath=" + m.SocketPath(), "-O", "exit", "u@h"}
	if !reflect.DeepEqual(invs[1].Args, wantExit) {
		t.Errorf("exit argv = %v\nwant %v", invs[1].Args, wantExit)
	}
}

func TestStartFailureCleansUp(t *testing.T) {
	h := newMuxHarness(t, mockexec.EnvMuxFail+"=1")
	var stderr bytes.Buffer
	cfg := h.config()
	cfg.Stderr = &stderr
	m, err := Start(context.Background(), cfg)
	if err == nil {
		_ = m.Close(context.Background())
		t.Fatal("Start succeeded, want the master failure")
	}
	if !strings.Contains(err.Error(), "Connection refused") {
		t.Errorf("error %q lacks the ssh diagnostic", err)
	}
	if !strings.Contains(stderr.String(), "Connection refused") {
		t.Errorf("master stderr not forwarded: %q", stderr.String())
	}
	if ents := h.baseEntries(); len(ents) != 0 {
		t.Errorf("control directory left behind: %v", ents)
	}
}

func TestStartWithoutSocketCleansUp(t *testing.T) {
	h := newMuxHarness(t, mockexec.EnvMuxNoSocket+"=1")
	m, err := Start(context.Background(), h.config())
	if err == nil {
		_ = m.Close(context.Background())
		t.Fatal("Start succeeded without a control socket")
	}
	if ents := h.baseEntries(); len(ents) != 0 {
		t.Errorf("control directory left behind: %v", ents)
	}
	for _, inv := range h.invocations() {
		for _, a := range inv.Args {
			if a == "-O" {
				t.Errorf("-O exit sent with no socket: %v", inv.Args)
			}
		}
	}
}

func TestStartCancelled(t *testing.T) {
	h := newMuxHarness(t, mockexec.EnvMuxStartSleepMS+"=30000")
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	m, err := Start(ctx, h.config())
	if err == nil {
		_ = m.Close(context.Background())
		t.Fatal("Start succeeded after cancellation")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("error = %v, want the context deadline", err)
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Errorf("cancelled Start took %v", d)
	}
	if ents := h.baseEntries(); len(ents) != 0 {
		t.Errorf("control directory left behind: %v", ents)
	}
	h.waitMastersGone()
}

func TestCloseAfterMasterDied(t *testing.T) {
	h := newMuxHarness(t)
	m, err := Start(context.Background(), h.config())
	if err != nil {
		t.Fatal(err)
	}
	// The master exits on its own (idle ControlPersist, lost connection):
	// the socket disappears and Close must still succeed and clean up.
	// SIGKILL leaves a stale socket file behind, like a crashed master.
	h.killMasters()
	h.waitMastersGone()
	if !isSocket(m.SocketPath()) {
		t.Fatal("expected a stale control socket")
	}
	if err := m.Close(context.Background()); err != nil {
		t.Errorf("Close after master death: %v", err)
	}
	if _, err := os.Lstat(m.Dir()); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("control dir still exists: %v", err)
	}
}

func TestSocketPathTooLong(t *testing.T) {
	h := newMuxHarness(t)
	deep := filepath.Join(h.base, strings.Repeat("d", 100))
	if err := os.Mkdir(deep, 0o700); err != nil {
		t.Fatal(err)
	}
	cfg := h.config()
	cfg.BaseDir = deep
	if m, err := Start(context.Background(), cfg); err == nil {
		_ = m.Close(context.Background())
		t.Fatal("Start accepted an over-long control socket path")
	}
	ents, err := os.ReadDir(deep)
	if err != nil {
		t.Fatal(err)
	}
	if len(ents) != 0 {
		t.Errorf("control directory left behind: %v", ents)
	}
	if len(h.invocations()) != 0 {
		t.Error("ssh ran despite the invalid socket path")
	}
}

func TestDefaultBaseDirIsShort(t *testing.T) {
	// macOS sets TMPDIR to a deep /var/folders/.../T/ path; the default
	// must not follow it.
	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), strings.Repeat("t", 80)))
	base := defaultBaseDir()
	// "catsync-" plus MkdirTemp's random suffix plus "/m".
	if n := len(base) + len("/catsync-") + 10 + len("/m"); n > maxControlPath {
		t.Errorf("default base %q yields %d-byte socket paths, over %d", base, n, maxControlPath)
	}
}

// TestControlDirUnderSymlinkedBase: on macOS /tmp is a symlink to
// /private/tmp. A base reached through a symlink is accepted and keeps its
// short spelling in the socket path; only the control directory itself
// must be a real directory (TestVerifyControlDirRejects).
func TestControlDirUnderSymlinkedBase(t *testing.T) {
	target := shortTempDir(t)
	link := target + "-link"
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(link) })
	h := newMuxHarness(t)
	cfg := h.config()
	cfg.BaseDir = link
	m, err := Start(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Start under a symlinked base: %v", err)
	}
	if got := filepath.Dir(m.Dir()); got != link {
		t.Errorf("control directory parent = %q, want the base as given (%q)", got, link)
	}
	fi, err := os.Lstat(m.Dir())
	if err != nil || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
		t.Errorf("control directory is not a real directory: %v %v", fi, err)
	}
	if err := m.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(m.Dir()); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("control dir still exists: %v", err)
	}
}
