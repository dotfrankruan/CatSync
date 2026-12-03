//go:build unix

package sshmux

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/process"
	"github.com/dotfrankruan/CatSync/internal/testutil/mockexec"
)

// countingGate is a RunGated direct hook that counts the direct attempts
// it admits.
func countingGate(n *atomic.Int32) func(context.Context, func() error) error {
	return func(_ context.Context, run func() error) error {
		n.Add(1)
		return run()
	}
}

// batchAuxSpec is auxSpec with -o BatchMode=yes after the program, as the
// executor builds helper commands while stages overlap.
func batchAuxSpec(h *muxHarness, m *Master, cmd string) process.Spec {
	spec := auxSpec(h, m, nil, nil, cmd)
	spec.Args = append([]string{"-o", "BatchMode=yes"}, spec.Args...)
	return spec
}

// TestRunGatedMasterSessionTakesNoLogin: a command served as a session on
// the live master makes no login and never enters the direct gate; a
// command that does not use the master enters it once.
func TestRunGatedMasterSessionTakesNoLogin(t *testing.T) {
	h, stats := newScriptedHarness(t, "")
	m, err := Start(context.Background(), h.config())
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(context.Background())
	var direct atomic.Int32
	for i := 0; i < 3; i++ {
		if err := m.RunGated(context.Background(), batchAuxSpec(h, m, "true"), countingGate(&direct)); err != nil {
			t.Fatal(err)
		}
	}
	if opens, _, _ := readStats(t, stats); len(opens) != 3 {
		t.Fatalf("mux sessions = %d, want 3", len(opens))
	}
	if got := direct.Load(); got != 0 {
		t.Errorf("direct gate entered %d times for master sessions, want 0", got)
	}
	plain := process.Spec{Name: h.ssh, Args: []string{"-o", "BatchMode=yes", "-T", "u@h", "true"}, Env: h.env}
	if err := m.RunGated(context.Background(), plain, countingGate(&direct)); err != nil {
		t.Fatal(err)
	}
	if got := direct.Load(); got != 1 {
		t.Errorf("direct gate entered %d times for a command without the master, want 1", got)
	}
	var nilMaster *Master
	if err := nilMaster.RunGated(context.Background(), plain, countingGate(&direct)); err != nil {
		t.Fatal(err)
	}
	if got := direct.Load(); got != 2 {
		t.Errorf("direct gate entered %d times after a nil master's command, want 2", got)
	}
}

// TestRunGatedRetryTakesLogin: every direct retry
// after a fatal refusal enters the gate once and keeps -o BatchMode=yes, so
// a fallback while stages overlap can neither prompt nor exceed the
// run-wide login limit.
func TestRunGatedRetryTakesLogin(t *testing.T) {
	h, stats := newScriptedHarness(t, "", mockexec.EnvMuxMaxSessions+"=2", mockexec.EnvMuxHoldMS+"=300", mockexec.EnvMuxRefuseFatal+"=1")
	cfg := h.config()
	cfg.MaxClients = 4
	m, err := Start(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(context.Background())
	var direct atomic.Int32
	runConcurrently(t, 4, func(int) error {
		return m.RunGated(context.Background(), batchAuxSpec(h, m, "true"), countingGate(&direct))
	})
	_, refused, _ := readStats(t, stats)
	if refused == 0 {
		t.Fatal("no session was refused; the test did not exercise the retry")
	}
	if got := int(direct.Load()); got != refused {
		t.Errorf("direct gate entries = %d, want one per refused session (%d)", got, refused)
	}
	assertDirectKeepBatchMode(t, h.invocations(), refused)
}

// TestRunGatedDeadMasterTakesLogin: once the master is given up, every
// command connects directly through the gate, with BatchMode kept.
func TestRunGatedDeadMasterTakesLogin(t *testing.T) {
	h, _ := newScriptedHarness(t, "")
	cfg := h.config()
	cfg.Keepalive = time.Hour
	m, err := Start(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(context.Background())
	h.killMasters()
	h.waitMastersGone()
	var direct atomic.Int32
	// The first command finds the stale socket; OpenSSH's client falls
	// back by itself inside that attempt, and the master is given up.
	if err := m.RunGated(context.Background(), batchAuxSpec(h, m, "true"), countingGate(&direct)); err != nil {
		t.Fatal(err)
	}
	if m.Usable() {
		t.Fatal("master still usable after its death was reported")
	}
	before := direct.Load()
	for i := 0; i < 2; i++ {
		if err := m.RunGated(context.Background(), batchAuxSpec(h, m, "true"), countingGate(&direct)); err != nil {
			t.Fatal(err)
		}
	}
	if got := direct.Load() - before; got != 2 {
		t.Errorf("direct gate entries after the master was given up = %d, want 2", got)
	}
	assertDirectKeepBatchMode(t, h.invocations(), 2)
}

// assertDirectKeepBatchMode checks that want direct (ControlPath=none)
// invocations happened and that each still carries -o BatchMode=yes.
func assertDirectKeepBatchMode(t *testing.T, invs []mockexec.Invocation, want int) {
	t.Helper()
	n := 0
	for _, inv := range invs {
		joined := "\x00" + strings.Join(inv.Args, "\x00") + "\x00"
		if !strings.Contains(joined, "\x00ControlPath=none\x00") {
			continue
		}
		n++
		if !strings.Contains(joined, "\x00-o\x00BatchMode=yes\x00") {
			t.Errorf("direct attempt lost BatchMode: %v", inv.Args)
		}
	}
	if n != want {
		t.Errorf("direct attempts = %d, want %d", n, want)
	}
}
