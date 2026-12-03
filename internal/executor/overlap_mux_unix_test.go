//go:build unix

package executor

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/discovery"
	"github.com/dotfrankruan/CatSync/internal/process"
	"github.com/dotfrankruan/CatSync/internal/sshmux"
	"github.com/dotfrankruan/CatSync/internal/state"
	"github.com/dotfrankruan/CatSync/internal/testutil/mockexec"
)

func argvHas(args []string, opt string) bool {
	for i := 0; i+1 < len(args); i++ {
		if args[i] == "-o" && args[i+1] == opt {
			return true
		}
	}
	return false
}

// TestRunAuxLoginSlotOnlyForDirectLogins pins the login-limit rule for
// auxiliary commands while stages overlap: a command served as a session
// on the live master makes no login and runs although every login slot is
// taken; a command that connects directly waits for a slot.
func TestRunAuxLoginSlotOnlyForDirectLogins(t *testing.T) {
	mux := newMuxEnv(t)
	h := newHarness(t)
	h.writeScript("ssh", "exit=0\n")
	env := append(h.config().Env, mux.env())
	m, err := sshmux.Start(context.Background(), sshmux.Config{Program: h.progs["ssh"], User: "u", Host: "h", Env: env, BaseDir: mux.base})
	if err != nil {
		t.Fatal(err)
	}
	e, err := newExecutor(Config{StateDir: h.stateDir, Programs: h.config().Programs, Env: env})
	if err != nil {
		t.Fatal(err)
	}
	e.mux = m
	e.overlap = &overlapRun{logins: newLoginGate(1)}
	hold, err := e.overlap.logins.acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	viaMaster := append(append([]string{"-o", "BatchMode=yes"}, m.ClientOptions()...), "-T", "u@h", "true")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := e.runAux(ctx, process.Spec{Name: h.progs["ssh"], Args: viaMaster, Env: env}); err != nil {
		t.Fatalf("command through the master with every login slot taken: %v", err)
	}
	cancel()
	direct := []string{"-o", "BatchMode=yes", "-T", "u@h", "true"}
	ctx, cancel = context.WithTimeout(context.Background(), 300*time.Millisecond)
	err = e.runAux(ctx, process.Spec{Name: h.progs["ssh"], Args: direct, Env: env})
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("direct command with every login slot taken = %v, want it to wait for a slot", err)
	}
	hold()
	if err := e.runAux(context.Background(), process.Spec{Name: h.progs["ssh"], Args: direct, Env: env}); err != nil {
		t.Fatalf("direct command with a free slot: %v", err)
	}
	if _, peak := e.overlap.logins.stats(); peak != 1 {
		t.Errorf("login peak = %d, want 1", peak)
	}
	// A master given up (here: closed) routes later commands directly,
	// through the limiter.
	e.overlap = &overlapRun{logins: newLoginGate(1)}
	e.mux = nil
	if err := m.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := e.runAux(context.Background(), process.Spec{Name: h.progs["ssh"], Args: direct, Env: env}); err != nil {
		t.Fatal(err)
	}
	if _, peak := e.overlap.logins.stats(); peak != 1 {
		t.Errorf("login peak without a master = %d, want 1", peak)
	}
	mux.assertCleanedUp()
}

// TestOverlapWithSSHMuxAuto runs all three new-file stages at once with
// --ssh-mux auto and checks how the overlap and the master fit together:
//   - the master starts (in the foreground) before the no-prompt probe;
//   - the probe logs in like a data stream: BatchMode plus the explicit
//     opt-out, never through the master;
//   - per-file helper commands go through the master and carry BatchMode,
//     so a direct fallback could not prompt either;
//   - helpers served by the master take no login slot, so the logins in
//     progress (SFTP logins, rsync batches, direct helpers) stay within the
//     run-wide limit.
//
// The last point is a hard bound only for logins CatSync gates, which here
// is all of them: no MaxSessions refusal and a live master mean no ssh
// connects directly inside a mux attempt, and rsyncLoginHold is set past
// the test's length, so an rsync batch (whose mock prints no progress)
// holds its slot until it exits however slow the runner is. With the
// default 3 s hold a batch slower than that would legitimately count past
// the limit (the documented rsync heuristic), which this test must not
// fail on.
func TestOverlapWithSSHMuxAuto(t *testing.T) {
	requireSFTPServer(t)
	setRsyncLoginHold(t, time.Hour)
	mux := newMuxEnv(t)
	h := newHarness(t)
	run := craftOverlapRun(t, h, 4, 6, 2, 3, 4)
	track := filepath.Join(t.TempDir(), "logins.log")
	stats := filepath.Join(t.TempDir(), "mux-stats")
	h.writeScript("ssh", "match=if [ -d\nstdout_file="+h.writeManifest("post", manifestContent())+"\n")
	h.writeScript("rsync", "track_log="+track+"\nsleep_ms=300\nexit=0\n")
	cfg := Config{
		StateDir: h.stateDir,
		Programs: h.config().Programs,
		SSHMux:   sshmux.ModeAuto,
		Env: h.nativeEnv(mux.env(),
			mockexec.EnvMuxStats+"="+stats,
			mockexec.EnvSSHLoginLog+"="+track,
			mockexec.EnvSFTPDialDelayMS+"=200",
			mockexec.EnvSSHHelperDelayMS+"=30",
		),
	}
	limit, peak := -1, -1
	resumed, err := resumeWith(context.Background(), cfg, run.ID, func(e *Executor) {
		e.overlapLoginsHook = func(l, p int) { limit, peak = l, p }
	})
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if resumed.Status != state.StatusCompleted {
		t.Fatalf("run = %s (%q)", resumed.Status, resumed.Error)
	}
	if limit != overlapSSHLogins {
		t.Fatalf("login limit = %d (stages overlapped: %v), want %d", limit, limit >= 0, overlapSSHLogins)
	}
	if peak > limit {
		t.Errorf("limiter peak = %d, over the limit %d", peak, limit)
	}
	requireBalancedLoginLog(t, track)
	if got := maxObservedConcurrency(t, track); got > limit {
		t.Errorf("logins in progress at once = %d, over the limit %d", got, limit)
		logLoginLog(t, track)
	}
	k := classifySSH(h.invocations())
	if len(k.master) != 1 {
		t.Fatalf("master starts = %d, want 1", len(k.master))
	}
	sock := controlPathOf(t, k.master[0])
	ssh := toolInvocations(h.invocations(), "ssh")
	masterAt, probeAt := -1, -1
	var touches, touchesViaMaster int
	for i, inv := range ssh {
		joined := strings.Join(inv.Args, " ")
		switch {
		case strings.Contains(joined, "ControlMaster=yes"):
			masterAt = i
		case strings.Contains(joined, discovery.NoPromptProbeCommand):
			probeAt = i
			if !argvHas(inv.Args, "BatchMode=yes") || !argvHas(inv.Args, "ControlMaster=no") || !argvHas(inv.Args, "ControlPath=none") {
				t.Errorf("no-prompt probe argv %v lacks BatchMode or the data-stream opt-out", inv.Args)
			}
			if argvHas(inv.Args, "ControlPath="+sock) {
				t.Errorf("no-prompt probe rides the master: %v", inv.Args)
			}
		case strings.Contains(joined, "touch -m -d @"):
			touches++
			if argvHas(inv.Args, "ControlPath="+sock) {
				touchesViaMaster++
			}
			if !argvHas(inv.Args, "BatchMode=yes") {
				t.Errorf("helper during overlap lacks BatchMode: %v", inv.Args)
			}
		}
	}
	if masterAt < 0 || probeAt < 0 || masterAt > probeAt {
		t.Errorf("master at %d, probe at %d: the master must start before the probe", masterAt, probeAt)
	}
	if touches == 0 || touchesViaMaster != touches {
		t.Errorf("touch helpers = %d, through the master = %d; want all through it", touches, touchesViaMaster)
	}
	if opens, _, _ := muxStats(t, stats); len(opens) < touches {
		t.Errorf("mux sessions = %d, want at least one per touch (%d)", len(opens), touches)
	}
	for _, inv := range k.sftp {
		if !argvHas(inv.Args, "ControlPath=none") || !argvHas(inv.Args, "BatchMode=yes") {
			t.Errorf("SFTP session during overlap lacks the opt-out or BatchMode: %v", inv.Args)
		}
	}
	for _, inv := range toolInvocations(h.invocations(), "rsync") {
		if tr := rsyncTransport(t, inv); !strings.Contains(tr, "-o ControlMaster=no -o ControlPath=none -o BatchMode=yes") {
			t.Errorf("rsync -e during overlap = %q, want the opt-out followed by BatchMode", tr)
		}
	}
	for i := 0; i < 2; i++ {
		h.requireSameFile("big-" + string(rune('0'+i)) + ".bin")
	}
	mux.assertCleanedUp()
}

// requireBalancedLoginLog fails the test when a process in a login log
// (mockexec.EnvSSHLoginLog merged with rsync's track_log) logged a "start"
// without an "end" or the other way round. maxObservedConcurrency would
// count such a process as logging in for the rest of the run and report a
// concurrency the limiter never allowed.
func requireBalancedLoginLog(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read login log: %v", err)
	}
	open := map[string]int{}
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		event, pid, _ := strings.Cut(line, " ")
		switch event {
		case "start":
			open[pid]++
		case "end":
			open[pid]--
		}
	}
	for pid, n := range open {
		if n != 0 {
			t.Errorf("login log: process %s has %+d unmatched start line(s)", pid, n)
		}
	}
	if t.Failed() {
		logLoginLog(t, path)
	}
}

func logLoginLog(t *testing.T, path string) {
	t.Helper()
	data, _ := os.ReadFile(path)
	t.Logf("login log:\n%s", data)
}

// TestOverlapWithUserControlMaster: ssh -G shows the user's own
// ControlPath, so --ssh-mux auto settles on off. Overlap still needs the
// no-prompt probe and BatchMode everywhere, but no ssh CatSync starts may
// carry a ControlMaster/ControlPath option: the probe, the SFTP sessions,
// rsync -e, and the helpers all use the user's master exactly as
// ssh_config says.
func TestOverlapWithUserControlMaster(t *testing.T) {
	requireSFTPServer(t)
	mux := newMuxEnv(t)
	h := newHarness(t)
	run := craftOverlapRun(t, h, 4, 4, 1, 3, 2)
	h.writeScript("ssh", "match=if [ -d\nstdout_file="+h.writeManifest("post", manifestContent())+"\n")
	h.writeScript("rsync", "exit=0\n")
	cfg := Config{
		StateDir: h.stateDir,
		Programs: h.config().Programs,
		SSHMux:   sshmux.ModeAuto,
		Env: h.nativeEnv(mux.env(),
			mockexec.EnvSSHConfigDump+"=controlmaster auto\ncontrolpath /home/u/.ssh/cm-abc\nconnecttimeout none\n"),
	}
	overlapped := false
	resumed, err := resumeWith(context.Background(), cfg, run.ID, func(e *Executor) {
		e.overlapLoginsHook = func(int, int) { overlapped = true }
	})
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if resumed.Status != state.StatusCompleted || !overlapped {
		t.Fatalf("run = %s (%q), overlapped = %v", resumed.Status, resumed.Error, overlapped)
	}
	var probes int
	for _, inv := range h.invocations() {
		joined := strings.Join(inv.Args, " ")
		if strings.Contains(joined, "ControlMaster=") || strings.Contains(joined, "ControlPath=") {
			t.Errorf("%s argv overrides the user's master: %v", inv.Tool, inv.Args)
		}
		if strings.Contains(joined, discovery.NoPromptProbeCommand) {
			probes++
			if !argvHas(inv.Args, "BatchMode=yes") {
				t.Errorf("probe lacks BatchMode: %v", inv.Args)
			}
		}
		if inv.Tool == "ssh" && strings.Contains(joined, "touch -m -d @") && !argvHas(inv.Args, "BatchMode=yes") {
			t.Errorf("helper during overlap lacks BatchMode: %v", inv.Args)
		}
	}
	if probes != 1 {
		t.Errorf("no-prompt probes = %d, want 1", probes)
	}
	if len(mux.masterPIDs()) != 0 {
		t.Error("a private master started although ssh_config has its own")
	}
	mux.assertCleanedUp()
}

// TestRPCConcurrencyCoversOverlappingStages: the MaxConns precheck's RPC
// share is --jobs when one stage runs at a time and grows to both native
// stages' running files (plus parallel-rsync's stage-level RPC) when the
// stages may overlap.
func TestRPCConcurrencyCoversOverlappingStages(t *testing.T) {
	for _, tc := range []struct {
		jobs, large, sftpSmall, batches, want int
	}{
		{4, 0, 0, 0, 4},
		{4, 8, 0, 0, 4}, // one stage: --jobs
		{4, 0, 9, 0, 4}, // one stage: --jobs
		{4, 1, 4, 0, 5}, // overlap: 1 large + 4 small files at once
		{4, 4, 4, 2, 9}, // overlap: 4 + 4 files and parallel-rsync
		{4, 1, 0, 3, 4}, // overlap, but fewer RPCs than --jobs
		{0, 2, 2, 0, 2}, // jobs below 1 counts as 1 per stage
		{8, 3, 2, 1, 8}, // never below --jobs
		{2, 64, 64, 64, 5},
	} {
		got := rpcConcurrency(tc.jobs, tc.large, tc.sftpSmall, tc.batches)
		if got != tc.want {
			t.Errorf("rpcConcurrency(jobs=%d, large=%d, sftpSmall=%d, batches=%d) = %d, want %d", tc.jobs, tc.large, tc.sftpSmall, tc.batches, got, tc.want)
		}
	}
}
