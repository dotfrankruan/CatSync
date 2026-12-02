//go:build unix

package executor

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/discovery"
	"github.com/dotfrankruan/CatSync/internal/state"
	"github.com/dotfrankruan/CatSync/internal/testutil/mockexec"
)

// stageLog records stage boundaries reported through Executor.stageHook.
type stageLog struct {
	mu     sync.Mutex
	events []stageEvent
	on     func(stage, event string)
}

type stageEvent struct {
	stage, event string
	at           time.Time
}

func (l *stageLog) hook(stage, event string) {
	l.mu.Lock()
	l.events = append(l.events, stageEvent{stage, event, time.Now()})
	on := l.on
	l.mu.Unlock()
	if on != nil {
		on(stage, event)
	}
}

// at returns the time of the first matching event.
func (l *stageLog) at(t *testing.T, stage, event string) time.Time {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, ev := range l.events {
		if ev.stage == stage && ev.event == event {
			return ev.at
		}
	}
	t.Fatalf("no %s %s event in %v", stage, event, l.events)
	return time.Time{}
}

func (l *stageLog) has(stage, event string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, ev := range l.events {
		if ev.stage == stage && ev.event == event {
			return true
		}
	}
	return false
}

// withStageLog is a syncWith/resumeWith preparation that installs l.
func withStageLog(l *stageLog, sequential bool) func(*Executor) {
	return func(e *Executor) {
		e.stageHook = l.hook
		e.forceSequential = sequential
	}
}

func requireSFTPServer(t *testing.T) {
	t.Helper()
	if !mockexec.SFTPServerAvailable() {
		t.Skip("real sftp-server is unavailable")
	}
}

// writeRandomSrc writes a source file with random content.
func (h *harness) writeRandomSrc(rel string, size int) {
	h.t.Helper()
	p := filepath.Join(h.src, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		h.t.Fatal(err)
	}
	data := make([]byte, size)
	if _, err := rand.Read(data); err != nil {
		h.t.Fatal(err)
	}
	if err := os.WriteFile(p, data, 0o644); err != nil {
		h.t.Fatal(err)
	}
}

// requireSameFile compares a source file with its copy under the harness's
// remote directory byte for byte.
func (h *harness) requireSameFile(rel string) {
	h.t.Helper()
	want, err := os.ReadFile(filepath.Join(h.src, filepath.FromSlash(rel)))
	if err != nil {
		h.t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(h.remoteDir, filepath.FromSlash(rel)))
	if err != nil {
		h.t.Fatalf("%s missing at the destination: %v", rel, err)
	}
	if !bytes.Equal(got, want) {
		h.t.Errorf("%s: destination content differs from the source", rel)
	}
}

func rsyncTransportValue(args []string) string {
	for i, a := range args {
		if a == "-e" && i+1 < len(args) {
			return args[i+1]
		}
	}
	return ""
}

func isMirrorInvocation(args []string) bool {
	return strings.Contains(strings.Join(args, "\x00"), "--delete")
}

// TestOverlapRunsSmallAndLargeStagesTogether: the large file is copied while
// the small-file rsync batch is still running, and while they overlap every
// ssh CatSync starts carries BatchMode.
func TestOverlapRunsSmallAndLargeStagesTogether(t *testing.T) {
	requireSFTPServer(t)
	h := newHarness(t)
	h.writeSrc("small-a.txt", 10)
	h.writeSrc("dir/small-b.txt", 20)
	h.writeRandomSrc("dir/big.bin", 4096)
	h.scriptSSHFreshDest(h.writeManifest("post", manifestContent()))
	h.writeScript("rsync", "sleep_ms=1500\nexit=0\n")

	cfg := h.configNative()
	cfg.Verify = state.VerifyNone
	log := &stageLog{}
	run, err := syncWith(context.Background(), cfg, withStageLog(log, false))
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if run.Status != state.StatusCompleted {
		t.Fatalf("run = %s (%q), want completed", run.Status, run.Error)
	}
	largeStart, largeEnd := log.at(t, "native-large", "start"), log.at(t, "native-large", "end")
	smallStart, smallEnd := log.at(t, "parallel-rsync", "start"), log.at(t, "parallel-rsync", "end")
	if !largeStart.Before(smallEnd) || !smallStart.Before(largeEnd) {
		t.Errorf("stages did not overlap: native-large %v..%v, parallel-rsync %v..%v", largeStart, largeEnd, smallStart, smallEnd)
	}
	if !largeEnd.Before(smallEnd) {
		t.Errorf("native-large ended at %v, after the 1.5 s rsync batch ended at %v: it waited for the small-file stage", largeEnd, smallEnd)
	}
	if !log.at(t, "rsync", "start").After(smallEnd) || !log.at(t, "rsync", "start").After(largeEnd) {
		t.Error("the conservative rsync stage started before the new-file stages ended")
	}
	h.requireSameFile("dir/big.bin")

	invs := h.invocations()
	probes := 0
	for _, inv := range toolInvocations(invs, "ssh") {
		if strings.Contains(strings.Join(inv.Args, " "), discovery.NoPromptProbeCommand) {
			probes++
			if !hasBatchMode(inv.Args) {
				t.Errorf("probe %q lacks BatchMode", inv.Args)
			}
		}
		if last := inv.Args[len(inv.Args)-1]; strings.HasPrefix(last, "mkdir -p ") && !hasBatchMode(inv.Args) {
			t.Errorf("mkdir helper %q started while stages overlap lacks BatchMode", inv.Args)
		}
	}
	if probes != 1 {
		t.Errorf("no-prompt probes = %d, want 1", probes)
	}
	for _, inv := range toolInvocations(invs, "rsync") {
		if got := rsyncTransportValue(inv.Args); !strings.HasSuffix(got, " -o BatchMode=yes") {
			t.Errorf("rsync -e %q lacks BatchMode while stages overlap", got)
		}
	}
	for _, inv := range sftpSessionInvocations(invs) {
		if !hasBatchMode(inv.Args) {
			t.Errorf("sftp session %q lacks BatchMode while stages overlap", inv.Args)
		}
	}
}

// TestOverlapRespectsConnectionBudget: --jobs 2 --streams 2 gives a budget
// of 4 connections. The rsync batches hold 2 for the whole native stage (they
// wait until it ends), so the large-file pool, which could hold 4 sessions,
// must stay at 2. The peak is measured on the processes themselves.
func TestOverlapRespectsConnectionBudget(t *testing.T) {
	requireSFTPServer(t)
	h := newHarness(t)
	for i := 0; i < 6; i++ {
		h.writeSrc(fmt.Sprintf("small-%d.txt", i), 400) // two per batch: 3 batches
	}
	for i := 0; i < 3; i++ {
		h.writeRandomSrc(fmt.Sprintf("big-%d.bin", i), 4<<20)
	}
	track := filepath.Join(t.TempDir(), "track.log")
	release := filepath.Join(t.TempDir(), "native-large-done")
	h.scriptSSHFreshDest(h.writeManifest("post", manifestContent()))
	h.writeScript("rsync", "track_log="+track+"\nwait_for="+release+"\nexit=0\n")

	cfg := h.configNative()
	cfg.Jobs, cfg.Streams = 2, 2
	cfg.Verify = state.VerifyNone
	cfg.Env = h.nativeEnv(mockexec.EnvSFTPTrackLog + "=" + track)
	log := &stageLog{on: func(stage, event string) {
		if stage == "native-large" && event == "end" {
			if err := os.WriteFile(release, nil, 0o600); err != nil {
				t.Error(err)
			}
		}
	}}
	run, err := syncWith(context.Background(), cfg, withStageLog(log, false))
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if run.Status != state.StatusCompleted {
		t.Fatalf("run = %s (%q), want completed", run.Status, run.Error)
	}
	if !log.at(t, "native-large", "end").Before(log.at(t, "parallel-rsync", "end")) {
		t.Error("native-large did not finish while the rsync batches were running")
	}
	peak := maxObservedConcurrency(t, track)
	if limit := overlapBudget(cfg.Jobs, cfg.Streams); peak > limit {
		t.Errorf("peak concurrent rsync + sftp processes = %d, want at most the budget %d", peak, limit)
	}
	if peak < 3 {
		t.Errorf("peak concurrent rsync + sftp processes = %d, want at least 3 (2 rsync batches next to the SFTP pool)", peak)
	}
	for i := 0; i < 3; i++ {
		h.requireSameFile(fmt.Sprintf("big-%d.bin", i))
	}
	if got := len(toolInvocations(h.invocations(), "rsync")); got != 3 {
		t.Errorf("rsync batches = %d, want 3", got)
	}
}

// TestOverlapMirrorAndVerifyRunLast: in a sync, mirror reconciliation (the
// only deleting stage) and verification start only after every transfer
// stage, overlapping or not, has ended.
func TestOverlapMirrorAndVerifyRunLast(t *testing.T) {
	requireSFTPServer(t)
	h := newHarness(t)
	h.writeSrc("small.txt", 10)
	h.writeRandomSrc("big.bin", 4096)
	h.writeSrc("changed.txt", 50)
	pre := h.writeManifest("pre", manifestContent(manifestRecord("changed.txt", 7, time.Unix(1700000000, 0))))
	post := h.writeManifest("post", manifestContent(
		h.newFileRecord("small.txt"), h.newFileRecord("big.bin"), h.newFileRecord("changed.txt")))
	h.writeScript("ssh", "match=if [ -d\nnth=1\nstdout_file="+pre+"\n---\nmatch=if [ -d\nstdout_file="+post+"\n")
	track := filepath.Join(t.TempDir(), "rsync.log")
	h.writeScript("rsync", "sleep_ms=300\ntrack_log="+track+"\nexit=0\n")

	cfg := h.configNative()
	cfg.Mirror = true
	cfg.Verify = state.VerifySize
	log := &stageLog{}
	run, err := syncWith(context.Background(), cfg, withStageLog(log, false))
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if run.Status != state.StatusCompleted || !run.MirrorReconciled {
		t.Fatalf("run = %s reconciled=%v (%q), want completed and reconciled", run.Status, run.MirrorReconciled, run.Error)
	}
	mirrorStart := log.at(t, "mirror-reconcile", "start")
	for _, st := range []string{"native-small", "parallel-rsync", "native-large", "rsync"} {
		if end := log.at(t, st, "end"); !end.Before(mirrorStart) {
			t.Errorf("mirror-reconcile started at %v, before %s ended at %v", mirrorStart, st, end)
		}
	}
	if !log.at(t, "mirror-reconcile", "end").Before(log.at(t, "verification", "start")) {
		t.Error("verification started before mirror reconciliation ended")
	}
	if !log.at(t, "native-large", "start").Before(log.at(t, "parallel-rsync", "end")) {
		t.Error("the new-file stages did not overlap")
	}
	rs := toolInvocations(h.invocations(), "rsync")
	if len(rs) != 3 || !isMirrorInvocation(rs[len(rs)-1].Args) {
		t.Fatalf("rsync invocations = %d, want 3 with the deleting mirror pass last", len(rs))
	}
	for _, inv := range rs[:len(rs)-1] {
		if isMirrorInvocation(inv.Args) {
			t.Errorf("a transfer stage rsync carries --delete: %v", inv.Args)
		}
	}
	// The mirror pass runs alone, without BatchMode (stages no longer
	// overlap), and every earlier rsync process had exited before it.
	if got := rsyncTransportValue(rs[len(rs)-1].Args); strings.Contains(got, "BatchMode") {
		t.Errorf("mirror rsync -e %q carries BatchMode outside the overlap", got)
	}
	if peak := maxObservedConcurrency(t, track); peak != 1 {
		t.Errorf("peak concurrent rsync processes = %d, want 1 (one batch, then the conservative stage, then the mirror)", peak)
	}
}

// TestOverlapStageFailureLetsOthersFinish: the large-file stage fails (no SFTP
// session can be opened) while the small-file stage is running. The small
// files still complete, the run fails with the native-large error, and sync
// never reaches the deleting mirror pass.
func TestOverlapStageFailureLetsOthersFinish(t *testing.T) {
	requireSFTPServer(t)
	for _, sequential := range []bool{false, true} {
		t.Run(fmt.Sprintf("sequential=%v", sequential), func(t *testing.T) {
			h := newHarness(t)
			h.writeSrc("small.txt", 10)
			h.writeRandomSrc("big.bin", 4096)
			h.scriptSSHFreshDest(h.writeManifest("post", manifestContent()))
			h.writeScript("rsync", "sleep_ms=500\nexit=0\n")

			cfg := h.configNative()
			cfg.Mirror = true
			cfg.Verify = state.VerifyNone
			cfg.Env = h.nativeEnv(mockexec.EnvSFTPFailFrom + "=1")
			log := &stageLog{}
			run, err := syncWith(context.Background(), cfg, withStageLog(log, sequential))
			if err == nil {
				t.Fatal("Sync = nil, want the native-large failure")
			}
			if errors.Is(err, ErrInvalidConfig) || errors.Is(err, context.Canceled) {
				t.Fatalf("Sync error = %v, want a run failure", err)
			}
			if !strings.Contains(err.Error(), "native-large stage") {
				t.Errorf("error = %v, want it to name the native-large stage", err)
			}
			if run.Status != state.StatusFailed {
				t.Errorf("run = %s, want failed", run.Status)
			}
			byPath := map[string]state.Task{}
			for _, task := range run.Tasks {
				byPath[task.Path] = task
			}
			if got := byPath["small.txt"].Status; got != state.StatusCompleted {
				t.Errorf("small.txt = %s (%q), want completed despite the other stage failing", got, byPath["small.txt"].Error)
			}
			if got := byPath["big.bin"].Status; got != state.StatusFailed {
				t.Errorf("big.bin = %s, want failed", got)
			}
			if log.has("mirror-reconcile", "start") {
				t.Error("mirror reconciliation ran after a failed transfer stage")
			}
			for _, inv := range toolInvocations(h.invocations(), "rsync") {
				if isMirrorInvocation(inv.Args) {
					t.Errorf("a deleting rsync ran after a failed stage: %v", inv.Args)
				}
			}
			overlapped := log.at(t, "native-large", "start").Before(log.at(t, "parallel-rsync", "end"))
			if overlapped == sequential {
				t.Errorf("overlapped = %v, want %v", overlapped, !sequential)
			}
		})
	}
}

// TestOverlapNeedsNoPromptProof: when the BatchMode probe fails (ssh would
// need a password, passphrase, PIN, or host-key confirmation), the stages run
// one after another and keep their historical, possibly prompting, ssh
// invocations.
func TestOverlapNeedsNoPromptProof(t *testing.T) {
	requireSFTPServer(t)
	h := newHarness(t)
	h.probeFails = true
	h.writeSrc("small.txt", 10)
	h.writeRandomSrc("big.bin", 4096)
	h.scriptSSHFreshDest(h.writeManifest("post", manifestContent()))
	h.writeScript("rsync", "sleep_ms=300\nexit=0\n")

	var stdout synchronizedBuffer
	cfg := h.configNative()
	cfg.Verify = state.VerifyNone
	cfg.Stdout = &stdout
	log := &stageLog{}
	run, err := syncWith(context.Background(), cfg, withStageLog(log, false))
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if run.Status != state.StatusCompleted {
		t.Fatalf("run = %s (%q)", run.Status, run.Error)
	}
	order := []string{"native-small", "parallel-rsync", "native-large", "rsync"}
	for i := 1; i < len(order); i++ {
		if !log.at(t, order[i-1], "end").Before(log.at(t, order[i], "start")) {
			t.Errorf("%s started before %s ended", order[i], order[i-1])
		}
	}
	if !strings.Contains(stdout.String(), "BatchMode probe failed") {
		t.Errorf("stdout does not explain the sequential order:\n%s", stdout.String())
	}
	invs := h.invocations()
	for _, inv := range toolInvocations(invs, "rsync") {
		if got := rsyncTransportValue(inv.Args); strings.Contains(got, "BatchMode") {
			t.Errorf("rsync -e %q carries BatchMode in a sequential run", got)
		}
	}
	sessions := sftpSessionInvocations(invs)
	if len(sessions) == 0 || hasBatchMode(sessions[0].Args) {
		t.Errorf("first sftp session must keep interactive auth in a sequential run: %v", sessions)
	}
}

// TestOverlapAuthRetryPromptsOnceAfterStages: with --on-auth-failure retry,
// a stage that fails authentication while stages overlap is not retried next
// to the running stages: the single prompt comes after every overlapping
// stage returned, and the stage is then retried on its own.
func TestOverlapAuthRetryPromptsOnceAfterStages(t *testing.T) {
	requireSFTPServer(t)
	h := newHarness(t)
	h.writeSrc("small.txt", 10)
	h.writeRandomSrc("big.bin", 4096)
	h.scriptSSHFreshDest(h.writeManifest("post", manifestContent()))
	authErr := h.writeManifest("auth", "Permission denied (publickey).\n")
	h.writeScript("rsync", "nth=1\nstderr_file="+authErr+"\nexit=255\n---\nexit=0\n")

	cfg := h.configNative()
	cfg.Verify = state.VerifyNone
	cfg.AuthRetry = 5
	log := &stageLog{}
	var promptsMu sync.Mutex
	var prompts []time.Time
	cfg.Prompt = func(string) (bool, error) {
		promptsMu.Lock()
		prompts = append(prompts, time.Now())
		promptsMu.Unlock()
		return true, nil
	}
	run, err := syncWith(context.Background(), cfg, withStageLog(log, false))
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if run.Status != state.StatusCompleted {
		t.Fatalf("run = %s (%q), want completed after the retry", run.Status, run.Error)
	}
	if len(prompts) != 1 {
		t.Fatalf("prompts = %d, want exactly 1", len(prompts))
	}
	for _, st := range []string{"native-small", "parallel-rsync", "native-large"} {
		if end := log.at(t, st, "end"); !end.Before(prompts[0]) {
			t.Errorf("the prompt came at %v, while %s was still running (ended %v)", prompts[0], st, end)
		}
	}
	if !log.has("parallel-rsync", "retry") || log.has("native-large", "retry") {
		t.Error("want only the failed parallel-rsync stage retried")
	}
	if got := len(toolInvocations(h.invocations(), "rsync")); got != 2 {
		t.Errorf("rsync invocations = %d, want 2 (rejected + retried)", got)
	}
	h.requireSameFile("big.bin")
}

// craftReroutableRun stores a run whose small files were planned for native
// SFTP (rsync was missing at planning time) and whose large file is a fresh
// native task. The server lacks hardlink@openssh.com, so native-small hands
// the small files to parallel-rsync and native-large hands the large file
// to the conservative rsync stage.
func craftReroutableRun(t *testing.T, h *harness) *state.Run {
	t.Helper()
	h.writeSrc("a.txt", 100)
	h.writeSrc("sub/b.txt", 200)
	h.writeRandomSrc("big.bin", 4096)
	store, err := state.NewStore(h.stateDir)
	if err != nil {
		t.Fatal(err)
	}
	id, err := state.NewID()
	if err != nil {
		t.Fatal(err)
	}
	run := &state.Run{
		ID:        id,
		Status:    state.StatusFailed,
		CreatedAt: time.Now().UTC(),
		Config: state.Config{
			Backend: state.BackendAuto, Verify: state.VerifyNone,
			Jobs: 2, Streams: 2, LargeThreshold: 1024, Transport: "ssh",
		},
		Source:      state.Source{Path: h.src},
		Destination: state.Destination{User: "u", Host: "h", Path: h.remoteDir},
		WorkDir:     h.src,
	}
	for rel, b := range map[string]state.Backend{"a.txt": state.BackendSFTP, "sub/b.txt": state.BackendSFTP, "big.bin": state.BackendMSCP} {
		size, mt := h.srcMeta(rel)
		run.Tasks = append(run.Tasks, state.Task{Path: rel, Size: size, ModTime: mt, DestSize: -1, Backend: b, Status: state.StatusPending})
	}
	if err := store.Save(run); err != nil {
		t.Fatal(err)
	}
	return run
}

// TestOverlapReroutedTasksAreTransferred: files rerouted away from the native
// stages are still transferred in the same run — the small files by
// parallel-rsync, which waits for native-small's routing decision, and the
// large file by the conservative stage, which runs after native-large.
func TestOverlapReroutedTasksAreTransferred(t *testing.T) {
	requireSFTPServer(t)
	for _, sequential := range []bool{false, true} {
		t.Run(fmt.Sprintf("sequential=%v", sequential), func(t *testing.T) {
			h := newHarness(t)
			run := craftReroutableRun(t, h)
			h.writeScript("ssh", "match=if [ -d\nstdout_file="+h.writeManifest("post", manifestContent())+"\n")
			h.writeScript("rsync", "exit=0\n")
			log := &stageLog{}
			resumed, err := resumeWith(context.Background(), Config{
				StateDir: h.stateDir,
				Programs: h.config().Programs,
				Env:      h.nativeEnv(mockexec.EnvSFTPNoExt + "=1"),
			}, run.ID, withStageLog(log, sequential))
			if err != nil {
				t.Fatalf("Resume: %v", err)
			}
			if resumed.Status != state.StatusCompleted {
				t.Fatalf("run = %s (%q), want completed", resumed.Status, resumed.Error)
			}
			want := map[string]state.Backend{"a.txt": state.BackendFPSync, "sub/b.txt": state.BackendFPSync, "big.bin": state.BackendRsync}
			for _, task := range resumed.Tasks {
				if task.Status != state.StatusCompleted || task.Backend != want[task.Path] {
					t.Errorf("task %s = %s via %s (%q), want completed via %s", task.Path, task.Status, task.Backend, task.Error, want[task.Path])
				}
			}
			var batch, conservative []string
			for _, inv := range toolInvocations(h.invocations(), "rsync") {
				if strings.Contains(strings.Join(inv.Args, "\x00"), "--no-implied-dirs") {
					batch = append(batch, stdinPaths(t, inv)...)
				} else {
					conservative = append(conservative, stdinPaths(t, inv)...)
				}
			}
			if fmt.Sprint(batch) != "[a.txt sub/b.txt]" {
				t.Errorf("parallel-rsync paths = %v, want the rerouted small files", batch)
			}
			if fmt.Sprint(conservative) != "[big.bin]" {
				t.Errorf("conservative rsync paths = %v, want the rerouted large file", conservative)
			}
			if !log.at(t, "native-small", "start").Before(log.at(t, "parallel-rsync", "start")) {
				t.Error("parallel-rsync started before native-small")
			}
		})
	}
}

// TestOverlapInterruptThenResumeIsByteExact: a run interrupted while the
// native small-file and large-file stages copy at the same time (and, in
// the sequential variant, while native-small copies alone) resumes to a
// byte-exact destination with no temporary object left behind: not by a
// file that was published and recorded complete when the interrupt
// cancelled its temp cleanup, and not by a file whose temp was being
// created when the interrupt arrived.
func TestOverlapInterruptThenResumeIsByteExact(t *testing.T) {
	requireSFTPServer(t)
	for _, sequential := range []bool{false, true} {
		t.Run(fmt.Sprintf("sequential=%v", sequential), func(t *testing.T) {
			testInterruptThenResumeIsByteExact(t, sequential)
		})
	}
}

func testInterruptThenResumeIsByteExact(t *testing.T, sequential bool) {
	h := newHarness(t)
	var small []string
	for i := 0; i < 40; i++ {
		rel := fmt.Sprintf("d%d/small-%02d.txt", i%4, i)
		h.writeRandomSrc(rel, 700)
		small = append(small, rel)
	}
	h.writeRandomSrc("big.bin", 96<<20)
	h.scriptSSHFreshDest(h.writeManifest("post", manifestContent()))

	cfg := noRsyncConfig(h)
	cfg.Verify = state.VerifyNone
	cfg.Jobs, cfg.Streams = 2, 2
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{})
	var startOnce sync.Once
	var both sync.WaitGroup
	both.Add(2)
	log := &stageLog{on: func(stage, event string) {
		if event != "start" {
			return
		}
		switch {
		case sequential && stage == "native-small":
			startOnce.Do(func() { close(started) })
		case !sequential && (stage == "native-small" || stage == "native-large"):
			both.Done()
		}
	}}
	if !sequential {
		go func() { both.Wait(); close(started) }()
	}
	go func() {
		select {
		case <-started:
		case <-ctx.Done():
			return
		}
		// Interrupt once a small file is published, so the stages are
		// mid-copy.
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) && ctx.Err() == nil {
			matches, _ := filepath.Glob(filepath.Join(h.remoteDir, "d*", "small-*.txt"))
			if len(matches) > 0 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		cancel()
	}()
	run, err := syncWith(ctx, cfg, withStageLog(log, sequential))
	if err == nil {
		t.Skipf("the run finished before the interruption (status %s); nothing to resume", run.Status)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Sync error = %v, want an interruption", err)
	}
	if !sequential && !log.at(t, "native-large", "start").Before(log.at(t, "native-small", "end")) {
		t.Fatal("the native stages did not overlap")
	}
	pending := 0
	for _, task := range run.Tasks {
		if task.Status == state.StatusRunning {
			t.Errorf("task %s still running after the interruption", task.Path)
		}
		if task.Status != state.StatusCompleted {
			pending++
		}
	}
	if pending == 0 {
		t.Fatal("no task left to resume after the interruption")
	}

	resumed, err := Resume(context.Background(), Config{StateDir: h.stateDir, Programs: cfg.Programs, Env: cfg.Env}, run.ID)
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if resumed.Status != state.StatusCompleted {
		t.Fatalf("resumed run = %s (%q), want completed", resumed.Status, resumed.Error)
	}
	for _, rel := range append(small, "big.bin") {
		h.requireSameFile(rel)
	}
	err = filepath.Walk(h.remoteDir, func(p string, fi os.FileInfo, err error) error {
		if err == nil && strings.HasPrefix(fi.Name(), ".catsync-tmp-") {
			t.Errorf("temporary object left behind (%d bytes): %s", fi.Size(), p)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestOverlapBudgetUnit covers the connection budget semaphore.
func TestOverlapBudgetUnit(t *testing.T) {
	b := newConnBudget(3)
	if got := b.tryAcquire(5); got != 3 {
		t.Fatalf("tryAcquire(5) = %d, want 3", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := b.acquire(ctx); err == nil {
		t.Fatal("acquire on a full budget did not wait")
	}
	done := make(chan error, 1)
	go func() { done <- b.acquire(context.Background()) }()
	b.release(1)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	actx, acancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer acancel()
	if _, err := b.admit(actx); err == nil {
		t.Fatal("admit on a full budget succeeded")
	}
	b.release(3)
	rel, err := b.admit(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	rel()
	rel() // idempotent
	if used, peak := b.stats(); used != 0 || peak != 3 {
		t.Errorf("used %d peak %d, want 0 and 3", used, peak)
	}
	if got := overlapBudget(4, 4); got != 16 {
		t.Errorf("overlapBudget(4, 4) = %d, want 16", got)
	}
	if got := overlapBudget(16, 16); got != MaxSSHConnections {
		t.Errorf("overlapBudget(16, 16) = %d, want %d", got, MaxSSHConnections)
	}
}
