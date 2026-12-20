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

	"github.com/dotfrankruan/CatSync/internal/backend/multistream"
	"github.com/dotfrankruan/CatSync/internal/process"
	"github.com/dotfrankruan/CatSync/internal/state"
	"github.com/dotfrankruan/CatSync/internal/target"
	"github.com/dotfrankruan/CatSync/internal/testutil/mockexec"
)

// TestOverlapAuthRetryRunsReroutedWork: native-small fails authentication
// before its hardlink decision (every BatchMode SFTP login is refused),
// so the overlapping parallel-rsync finds no work and returns. The retry
// after the prompt finds a server without hardlink@openssh.com and hands
// the small files to parallel-rsync, which has already run: it must run
// again, and the run completes only once those files are transferred. The
// sequential order (where the retry happens before parallel-rsync starts)
// gives the same result.
func TestOverlapAuthRetryRunsReroutedWork(t *testing.T) {
	requireSFTPServer(t)
	for _, sequential := range []bool{false, true} {
		t.Run(fmt.Sprintf("sequential=%v", sequential), func(t *testing.T) {
			h := newHarness(t)
			run := craftReroutableRun(t, h)
			h.writeScript("ssh", "match=if [ -d\nstdout_file="+h.writeManifest("post", manifestContent())+"\n")
			h.writeScript("rsync", "exit=0\n")
			log := &stageLog{}
			prompts := 0
			resumed, err := resumeWith(context.Background(), Config{
				StateDir:  h.stateDir,
				Programs:  h.config().Programs,
				Env:       h.nativeEnv(mockexec.EnvSFTPNoExt+"=1", mockexec.EnvSFTPRejectBatch+"=1"),
				AuthRetry: 5,
				Prompt: func(string) (bool, error) {
					prompts++
					return true, nil
				},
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
				t.Errorf("parallel-rsync paths = %v, want the rerouted small files once", batch)
			}
			if fmt.Sprint(conservative) != "[big.bin]" {
				t.Errorf("conservative rsync paths = %v, want the rerouted large file", conservative)
			}
			if sequential {
				if prompts != 0 || log.has("parallel-rsync", "late") {
					t.Errorf("sequential: prompts = %d, late parallel-rsync = %v; want neither (no BatchMode login)", prompts, log.has("parallel-rsync", "late"))
				}
				return
			}
			if prompts != 1 {
				t.Errorf("prompts = %d, want 1", prompts)
			}
			if !log.has("native-small", "retry") || !log.has("parallel-rsync", "late") {
				t.Error("want native-small retried and parallel-rsync run again for the rerouted files")
			}
			if late, retried := log.at(t, "parallel-rsync", "late"), log.at(t, "native-small", "retry"); !retried.Before(late) {
				t.Error("parallel-rsync ran its late work before native-small's retry")
			}
		})
	}
}

// TestFinalizeRefusesUnfinishedTasks: a planned task that no stage took
// (its backend is owned by no stage) keeps the run from completing: the run
// fails with a clear error, stays resumable, and a later resume that can
// transfer the task completes it. Skipped and unsupported tasks never trip
// the guard, and a dry run still completes with every task pending.
func TestFinalizeRefusesUnfinishedTasks(t *testing.T) {
	h := newHarness(t)
	h.writeSrc("orphan.txt", 10)
	h.writeSrc("same.txt", 20)
	h.scriptSSHFreshDest(h.writeManifest("post", manifestContent()))
	h.writeScript("rsync", "exit=0\n")
	store, err := state.NewStore(h.stateDir)
	if err != nil {
		t.Fatal(err)
	}
	id, err := state.NewID()
	if err != nil {
		t.Fatal(err)
	}
	size, mt := h.srcMeta("orphan.txt")
	ssize, smt := h.srcMeta("same.txt")
	run := &state.Run{
		ID: id, Status: state.StatusFailed, CreatedAt: time.Now().UTC(),
		Config: state.Config{
			Backend: state.BackendAuto, Verify: state.VerifyNone,
			Jobs: 1, Streams: 1, LargeThreshold: 1 << 20, Transport: "ssh",
		},
		Source:      state.Source{Path: h.src},
		Destination: state.Destination{User: "u", Host: "h", Path: "/data"},
		WorkDir:     h.src,
		Tasks: []state.Task{
			{Path: "orphan.txt", Size: size, ModTime: mt, DestSize: -1, Backend: state.BackendAuto, Status: state.StatusPending},
			{Path: "same.txt", Size: ssize, ModTime: smt, DestSize: ssize, Backend: state.BackendRsync, Status: state.StatusSkipped},
			{Path: "link", DestSize: -1, Backend: state.BackendRsync, Status: state.StatusUnsupported, Error: "symlink"},
		},
	}
	if err := store.Save(run); err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cfg := Config{StateDir: h.stateDir, Programs: h.config().Programs, Env: h.config().Env, Stderr: &stderr}
	got, err := Resume(context.Background(), cfg, id)
	if err == nil || !strings.Contains(err.Error(), "never transferred") || !strings.Contains(err.Error(), `"orphan.txt"`) {
		t.Fatalf("Resume = %v, want the never-transferred failure naming orphan.txt", err)
	}
	if got.Status != state.StatusFailed || !got.Resumable() {
		t.Fatalf("run = %s (resumable %v), want failed and resumable", got.Status, got.Resumable())
	}
	if !strings.Contains(stderr.String(), "never transferred") {
		t.Errorf("stderr = %q, want the warning", stderr.String())
	}
	loaded, err := store.Load(id)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Status != state.StatusFailed || loaded.Tasks[0].Status != state.StatusPending ||
		loaded.Tasks[1].Status != state.StatusSkipped || loaded.Tasks[2].Status != state.StatusUnsupported {
		t.Fatalf("persisted run = %s, tasks %s/%s/%s", loaded.Status, loaded.Tasks[0].Status, loaded.Tasks[1].Status, loaded.Tasks[2].Status)
	}

	// The task becomes transferable (an rsync-owned new file): the next
	// resume transfers it and completes the run around the skipped and
	// unsupported tasks.
	loaded.Tasks[0].Backend = state.BackendRsync
	if err := store.Save(loaded); err != nil {
		t.Fatal(err)
	}
	got, err = Resume(context.Background(), cfg, id)
	if err != nil {
		t.Fatalf("second Resume: %v", err)
	}
	if got.Status != state.StatusCompleted || got.Tasks[0].Status != state.StatusCompleted ||
		got.Tasks[1].Status != state.StatusSkipped || got.Tasks[2].Status != state.StatusUnsupported {
		t.Fatalf("second resume = %s, tasks %s/%s/%s", got.Status, got.Tasks[0].Status, got.Tasks[1].Status, got.Tasks[2].Status)
	}

	// A dry run never reaches the guard.
	dh := newHarness(t)
	dh.writeSrc("x.txt", 10)
	dh.scriptSSHFreshDest(dh.writeManifest("post", manifestContent()))
	dcfg := dh.config()
	dcfg.DryRun = true
	dry, err := Sync(context.Background(), dcfg)
	if err != nil || dry.Status != state.StatusCompleted || dry.Tasks[0].Status != state.StatusPending {
		t.Fatalf("dry run = %v, %+v; want completed with the task pending", err, dry)
	}
}

// TestOverlapProbeTimeoutRunsSequentially: a BatchMode probe that hangs
// (a security key waiting for a touch) is abandoned after
// noPromptProbeTimeout; the stages then run one after another, with a
// message that names the likely cause, and the run completes.
func TestOverlapProbeTimeoutRunsSequentially(t *testing.T) {
	requireSFTPServer(t)
	old := noPromptProbeTimeout
	noPromptProbeTimeout = 200 * time.Millisecond
	t.Cleanup(func() { noPromptProbeTimeout = old })

	h := newHarness(t)
	h.probeSleepMS = 30000
	h.writeSrc("small.txt", 10)
	h.writeRandomSrc("big.bin", 4096)
	h.scriptSSHFreshDest(h.writeManifest("post", manifestContent()))
	h.writeScript("rsync", "exit=0\n")
	cfg := h.configNative()
	cfg.Verify = state.VerifyNone
	var stderr bytes.Buffer
	cfg.Stderr = &stderr
	log := &stageLog{}
	overlapped := false
	began := time.Now()
	run, err := syncWith(context.Background(), cfg, func(e *Executor) {
		withStageLog(log, false)(e)
		e.overlapDoneHook = func(int, int) { overlapped = true }
	})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if run.Status != state.StatusCompleted {
		t.Fatalf("run = %s (%q)", run.Status, run.Error)
	}
	if elapsed := time.Since(began); elapsed > 10*time.Second {
		t.Errorf("run took %v; the hanging probe was not bounded", elapsed)
	}
	if overlapped {
		t.Error("stages overlapped although the probe never finished")
	}
	if !log.at(t, "parallel-rsync", "end").Before(log.at(t, "native-large", "start")) {
		t.Error("stages did not run one after another")
	}
	if !strings.Contains(stderr.String(), "security key") {
		t.Errorf("stderr = %q, want a message naming a security key", stderr.String())
	}
	h.requireSameFile("big.bin")
}

// TestOverlapDialTimeoutStageRunsAgainAlone: a stage whose BatchMode SFTP
// login timed out while stages overlapped (the error wraps
// multistream.ErrDialTimeout) is run again on its own after the group, with
// the sequential (possibly prompting) connection behavior, instead of
// failing the run.
func TestOverlapDialTimeoutStageRunsAgainAlone(t *testing.T) {
	requireSFTPServer(t)
	h := newHarness(t)
	h.writeSrc("small.txt", 10)
	h.writeRandomSrc("big.bin", 4096)
	h.scriptSSHFreshDest(h.writeManifest("post", manifestContent()))
	h.writeScript("rsync", "exit=0\n")
	cfg := h.configNative()
	cfg.Verify = state.VerifyNone
	var stderr bytes.Buffer
	cfg.Stderr = &stderr
	log := &stageLog{}
	var calls []bool // whether stages overlapped at each native-large call
	run, err := syncWith(context.Background(), cfg, func(e *Executor) {
		withStageLog(log, false)(e)
		e.stagesHook = func(stages []transferStage) []transferStage {
			for i := range stages {
				if stages[i].name != "native-large" {
					continue
				}
				fn := stages[i].fn
				stages[i].fn = func(ctx context.Context) error {
					calls = append(calls, e.overlap != nil)
					if len(calls) == 1 {
						return fmt.Errorf("native-large: cannot open SFTP sessions: %w after 15s", multistream.ErrDialTimeout)
					}
					return fn(ctx)
				}
			}
			return stages
		}
	})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if run.Status != state.StatusCompleted {
		t.Fatalf("run = %s (%q)", run.Status, run.Error)
	}
	if fmt.Sprint(calls) != "[true false]" {
		t.Errorf("native-large calls (overlapping?) = %v, want one overlapped, then one alone", calls)
	}
	if !log.has("native-large", "retry") {
		t.Error("native-large was not run again")
	}
	if !strings.Contains(stderr.String(), "did not finish under BatchMode") {
		t.Errorf("stderr = %q, want the rerun warning", stderr.String())
	}
	h.requireSameFile("big.bin")
}

// craftOverlapRun stores a fresh upload run with the given numbers of
// native-small (SFTP), parallel-rsync, and native-large tasks.
func craftOverlapRun(t *testing.T, h *harness, sftp, small, large int, jobs, streams int) *state.Run {
	t.Helper()
	store, err := state.NewStore(h.stateDir)
	if err != nil {
		t.Fatal(err)
	}
	id, err := state.NewID()
	if err != nil {
		t.Fatal(err)
	}
	run := &state.Run{
		ID: id, Status: state.StatusFailed, CreatedAt: time.Now().UTC(),
		Config: state.Config{
			Backend: state.BackendAuto, Verify: state.VerifyNone,
			Jobs: jobs, Streams: streams, LargeThreshold: 64 << 10, Transport: "ssh",
		},
		Source:      state.Source{Path: h.src},
		Destination: state.Destination{User: "u", Host: "h", Path: h.remoteDir},
		WorkDir:     h.src,
	}
	add := func(rel string, b state.Backend) {
		size, mt := h.srcMeta(rel)
		run.Tasks = append(run.Tasks, state.Task{Path: rel, Size: size, ModTime: mt, DestSize: -1, Backend: b, Status: state.StatusPending})
	}
	for i := 0; i < sftp; i++ {
		rel := fmt.Sprintf("n%d/native-%d.txt", i%2, i)
		h.writeRandomSrc(rel, 700)
		add(rel, state.BackendSFTP)
	}
	for i := 0; i < small; i++ {
		// 40 KiB against the 64 KiB threshold: one file per batch.
		rel := fmt.Sprintf("r/rsync-%d.txt", i)
		h.writeSrc(rel, 40<<10)
		add(rel, state.BackendFPSync)
	}
	for i := 0; i < large; i++ {
		rel := fmt.Sprintf("big-%d.bin", i)
		h.writeRandomSrc(rel, 1<<20)
		add(rel, state.BackendMSCP)
	}
	if err := store.Save(run); err != nil {
		t.Fatal(err)
	}
	return run
}

// TestOverlapLoginLimitAcrossPoolsAndRsync measures the logins in progress
// across both native pools, the rsync batches, and the per-file helper
// commands while all three stages overlap: every emulated SFTP login (until
// it answers the handshake), every helper command, and every rsync process
// (whose login CatSync cannot observe) is recorded, and at no time are more
// than the run-wide limit of 4 in progress, although each pool alone may
// dial 4 at once and parallel-rsync starts up to --jobs batches.
func TestOverlapLoginLimitAcrossPoolsAndRsync(t *testing.T) {
	requireSFTPServer(t)
	for i := 0; i < 2; i++ {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			h := newHarness(t)
			run := craftOverlapRun(t, h, 4, 6, 2, 3, 4)
			track := filepath.Join(t.TempDir(), "logins.log")
			h.writeScript("ssh", "match=if [ -d\nstdout_file="+h.writeManifest("post", manifestContent())+"\n")
			h.writeScript("rsync", "track_log="+track+"\nsleep_ms=400\nexit=0\n")
			cfg := Config{
				StateDir: h.stateDir,
				Programs: h.config().Programs,
				Env: h.nativeEnv(
					mockexec.EnvSSHLoginLog+"="+track,
					mockexec.EnvSFTPDialDelayMS+"=300",
					mockexec.EnvSSHHelperDelayMS+"=30",
				),
			}
			log := &stageLog{}
			limit, peak := -1, -1
			resumed, err := resumeWith(context.Background(), cfg, run.ID, func(e *Executor) {
				withStageLog(log, false)(e)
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
			if peak < 2 || peak > limit {
				t.Errorf("limiter peak = %d, want 2..%d", peak, limit)
			}
			if got := maxObservedConcurrency(t, track); got < 2 || got > limit {
				t.Errorf("logins in progress at once = %d, want 2..%d", got, limit)
			}
			for _, st := range []string{"native-small", "parallel-rsync", "native-large"} {
				if !log.has(st, "start") {
					t.Errorf("%s did not run", st)
				}
			}
			for i := 0; i < 2; i++ {
				h.requireSameFile(fmt.Sprintf("big-%d.bin", i))
			}
			for i := 0; i < 4; i++ {
				h.requireSameFile(fmt.Sprintf("n%d/native-%d.txt", i%2, i))
			}
		})
	}
}

// TestOverlapKeepsASlotForReroutedFiles: when native-small may reroute
// files to parallel-rsync (upload, auto, rsync installed) and parallel-rsync
// has no planned work, the plan keeps one budget slot for it. Even with
// every other slot taken by the native pools, rerouted files then get a
// slot at once instead of waiting for native-large's pool to end. Without
// a possible reroute, nothing is kept.
func TestOverlapKeepsASlotForReroutedFiles(t *testing.T) {
	h := newHarness(t)
	h.scriptSSHFreshDest(h.writeManifest("post", manifestContent()))
	h.writeScript("rsync", "exit=0\n")
	run := craftOverlapRun(t, h, 2, 0, 1, 2, 2)
	e, err := newExecutor(Config{StateDir: h.stateDir, Programs: h.config().Programs, Env: h.config().Env})
	if err != nil {
		t.Fatal(err)
	}
	e.run = run
	ov := e.planOverlap(context.Background())
	if ov == nil {
		t.Fatal("stages do not overlap")
	}
	if ov.smallReserved != 1 {
		t.Fatalf("slots kept for parallel-rsync = %d, want 1", ov.smallReserved)
	}
	// native-large's pool fills everything else.
	ov.budget.tryAcquire(ov.budget.limit)
	e.overlap = ov
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	have, release, err := e.smallFileSlots(ctx, 2)
	if err != nil || have < 1 {
		t.Fatalf("smallFileSlots = %d, %v; want a slot at once", have, err)
	}
	release(have)

	for _, tc := range []struct {
		name   string
		mutate func(*state.Run)
	}{
		{"download", func(r *state.Run) {
			r.Config.Direction = state.DirectionRemoteToLocal
			r.Source = state.Source{User: "u", Host: "h", Path: h.remoteDir}
			r.Destination = state.Destination{Path: h.src}
		}},
		{"forced backend", func(r *state.Run) { r.Config.Backend = state.BackendSFTP }},
	} {
		r := *run
		r.Tasks = append([]state.Task(nil), run.Tasks...)
		tc.mutate(&r)
		e.run = &r
		e.overlap = nil
		if ov := e.planOverlap(context.Background()); ov == nil || ov.smallReserved != 0 {
			t.Errorf("%s: plan = %+v, want overlap with no slot kept for parallel-rsync", tc.name, ov)
		}
	}
}

// TestOverlapDownloadNativeStages: a download whose small files go to
// native-small (rsync missing) and large files to native-large overlaps
// the two SFTP stages, both creating local parents in the same directories
// and revalidating the remote source under BatchMode, and the result is
// byte-exact with no temporary object left.
func TestOverlapDownloadNativeStages(t *testing.T) {
	requireSFTPServer(t)
	h := newHarness(t)
	mtime := time.Unix(1_700_400_000, 123_456_789)
	var rels []string
	write := func(rel string, size int) {
		p := filepath.Join(h.remoteDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, randomBytes(t, size), 0o640); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, mtime, mtime); err != nil {
			t.Fatal(err)
		}
		rels = append(rels, rel)
	}
	for i := 0; i < 8; i++ {
		write(fmt.Sprintf("d%d/small-%d.txt", i%2, i), 500)
	}
	write("d0/big.bin", 2<<20)
	write("d1/deeper/big2.bin", 2<<20)
	h.writeScript("ssh", "exit=0\n")
	cfg := noRsyncConfig(h)
	cfg.Direction = target.RemoteToLocal
	cfg.SourceDir = h.src
	cfg.Dest.Path = h.remoteDir
	cfg.Verify = state.VerifySize
	cfg.LargeThreshold = 64 << 10
	cfg.Jobs, cfg.Streams = 2, 2
	log := &stageLog{}
	run, err := syncWith(context.Background(), cfg, withStageLog(log, false))
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if run.Status != state.StatusCompleted {
		t.Fatalf("run = %s (%q)", run.Status, run.Error)
	}
	if !log.at(t, "native-large", "start").Before(log.at(t, "native-small", "end")) ||
		!log.at(t, "native-small", "start").Before(log.at(t, "native-large", "end")) {
		t.Fatal("the native download stages did not overlap")
	}
	for _, task := range run.Tasks {
		want := state.BackendSFTP
		if strings.Contains(task.Path, "big") {
			want = state.BackendMSCP
		}
		if task.Status != state.StatusCompleted || task.Backend != want {
			t.Errorf("task %s = %s via %s, want completed via %s", task.Path, task.Status, task.Backend, want)
		}
	}
	for _, rel := range rels {
		h.requireSameFile(rel)
	}
	err = filepath.Walk(h.src, func(p string, fi os.FileInfo, err error) error {
		if err == nil && strings.HasPrefix(fi.Name(), ".catsync-tmp-") {
			t.Errorf("temporary object left behind: %s", p)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	invs := h.invocations()
	for _, inv := range sftpSessionInvocations(invs) {
		if !hasBatchMode(inv.Args) {
			t.Errorf("sftp session %q lacks BatchMode while stages overlap", inv.Args)
		}
	}
	rechecks := 0
	for _, inv := range toolInvocations(invs, "ssh") {
		if strings.Contains(strings.Join(inv.Args, " "), "-mindepth 1") && hasBatchMode(inv.Args) {
			rechecks++
		}
	}
	if rechecks == 0 {
		t.Error("no remote source revalidation ran under BatchMode while stages overlapped")
	}
}

// TestOverlapRetriesADroppedRsyncLogin: while stages overlap, an rsync
// batch whose connection was closed before the remote side sent anything
// (rsync exit 255, "0 bytes received so far", as when sshd's MaxStartups
// drops a login) is started again instead of failing parallel-rsync.
func TestOverlapRetriesADroppedRsyncLogin(t *testing.T) {
	requireSFTPServer(t)
	old := rsyncLoginBackoff
	rsyncLoginBackoff = 10 * time.Millisecond
	t.Cleanup(func() { rsyncLoginBackoff = old })
	h := newHarness(t)
	h.writeSrc("small.txt", 10)
	h.writeRandomSrc("big.bin", 4096)
	h.scriptSSHFreshDest(h.writeManifest("post", manifestContent()))
	dropped := h.writeManifest("dropped", "kex_exchange_identification: read: Connection reset by peer\n"+
		"rsync: connection unexpectedly closed (0 bytes received so far) [sender]\n"+
		"rsync error: unexplained error (code 255) at io.c(232) [sender=3.2.7]\n")
	h.writeScript("rsync", "nth=1\nstderr_file="+dropped+"\nexit=255\n---\nexit=0\n")
	cfg := h.configNative()
	cfg.Verify = state.VerifyNone
	var stderr bytes.Buffer
	cfg.Stderr = &stderr
	overlapped := false
	run, err := syncWith(context.Background(), cfg, func(e *Executor) {
		e.overlapDoneHook = func(int, int) { overlapped = true }
	})
	if err != nil {
		t.Fatalf("Sync: %v (stderr %q)", err, stderr.String())
	}
	if !overlapped {
		t.Fatal("stages did not overlap")
	}
	if run.Status != state.StatusCompleted {
		t.Fatalf("run = %s (%q)", run.Status, run.Error)
	}
	if got := len(toolInvocations(h.invocations(), "rsync")); got != 2 {
		t.Errorf("rsync invocations = %d, want 2 (dropped + retried)", got)
	}
	if !strings.Contains(stderr.String(), "starting the batch again") {
		t.Errorf("stderr = %q, want the retry warning", stderr.String())
	}
}

// TestDroppedLogin pins which rsync failures count as a dropped login.
func TestDroppedLogin(t *testing.T) {
	exit := func(code int) error { return fmt.Errorf("rsync: %w", &process.ExitError{Name: "rsync", Code: code}) }
	closed := "rsync: connection unexpectedly closed (0 bytes received so far) [sender]\n"
	for _, tc := range []struct {
		name   string
		err    error
		stderr string
		want   bool
	}{
		{"dropped", exit(255), "Connection closed by 10.0.0.1 port 22\n" + closed, true},
		{"after data", exit(255), "rsync: connection unexpectedly closed (4096 bytes received so far) [sender]\n", false},
		{"auth", exit(255), "u@h: Permission denied (publickey).\n" + closed, false},
		{"protocol", exit(12), closed, false},
		{"other", errors.New("boom"), closed, false},
	} {
		if got := droppedLogin(tc.err, tc.stderr); got != tc.want {
			t.Errorf("%s: droppedLogin = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestLoginGate covers the run-wide login limiter.
func TestLoginGate(t *testing.T) {
	g := newLoginGate(2)
	a, err := g.acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	b, err := g.acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := g.acquire(ctx); err == nil {
		t.Fatal("a third login started past the limit")
	}
	a()
	a() // idempotent
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		c, err := g.acquire(context.Background())
		if err != nil {
			t.Error(err)
			return
		}
		c()
	}()
	wg.Wait()
	b()
	if inFlight, peak := g.stats(); inFlight != 0 || peak != 2 {
		t.Errorf("stats = %d in flight, peak %d; want 0, 2", inFlight, peak)
	}
}

// TestStandaloneParallelRsyncRetriesDroppedLogin covers a run containing only
// small files. planOverlap returns nil when just one backend has work, so
// parallel-rsync runs by itself. A dropped SSH login before rsync receives
// anything is still a transient login failure that must be retried, not a
// whole-stage failure that cancels every sibling batch.
func TestStandaloneParallelRsyncRetriesDroppedLogin(t *testing.T) {
	requireSFTPServer(t)
	old := rsyncLoginBackoff
	rsyncLoginBackoff = 10 * time.Millisecond
	t.Cleanup(func() { rsyncLoginBackoff = old })
	h := newHarness(t)
	h.writeSrc("small.txt", 10)
	h.scriptSSHFreshDest(h.writeManifest("post", manifestContent()))
	dropped := h.writeManifest("dropped", "Connection closed by 203.0.113.10 port 2222\n"+
		"rsync: connection unexpectedly closed (0 bytes received so far) [sender]\n"+
		"rsync error: unexplained error (code 255) at io.c(303) [sender=3.5.2]\n")
	h.writeScript("rsync", "nth=1\nstderr_file="+dropped+"\nexit=255\n---\nexit=0\n")
	cfg := h.configNative()
	cfg.Verify = state.VerifyNone
	var stderr bytes.Buffer
	cfg.Stderr = &stderr
	overlapped := false
	run, err := syncWith(context.Background(), cfg, func(e *Executor) {
		e.overlapDoneHook = func(int, int) { overlapped = true }
	})
	if err != nil {
		t.Fatalf("Sync: %v (stderr %s)", err, stderr.String())
	}
	if overlapped {
		t.Fatal("only one backend has work; stages should not overlap")
	}
	if run.Status != state.StatusCompleted {
		t.Fatalf("run = %s (%q), want completed", run.Status, run.Error)
	}
	if got := len(toolInvocations(h.invocations(), "rsync")); got != 2 {
		t.Errorf("rsync invocations = %d, want 2 (dropped + retried)", got)
	}
	if !strings.Contains(stderr.String(), "starting the batch again") {
		t.Errorf("stderr = %q, want the retry warning", stderr.String())
	}
}

// TestStandaloneRsyncLoginGate verifies that the pure small-file stage has
// the same login limit as overlapping stages. Without it, --jobs 32 loads
// dozens of simultaneous rsync SSH handshakes onto sshd's MaxStartups even
// though no other stage has work.
func TestStandaloneRsyncLoginGate(t *testing.T) {
	old := rsyncLoginHold
	rsyncLoginHold = time.Hour
	t.Cleanup(func() { rsyncLoginHold = old })
	e := &Executor{cfg: Config{Transport: "ssh"}}
	if e.overlap != nil {
		t.Fatal("test requires a standalone stage")
	}
	var releases []func()
	for i := 0; i < overlapSSHLogins; i++ {
		release, err := e.rsyncLogin(context.Background())
		if err != nil {
			t.Fatalf("login %d: %v", i, err)
		}
		releases = append(releases, release)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	if release, err := e.rsyncLogin(ctx); err == nil {
		release()
		t.Fatal("rsync login passed the standalone limit")
	} else if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked login error = %v, want deadline exceeded", err)
	}
	releases[0]()
	releases[0]() // release is idempotent
	next, err := e.rsyncLogin(context.Background())
	if err != nil {
		t.Fatalf("login after release: %v", err)
	}
	next()
	for _, release := range releases[1:] {
		release()
	}
	gate := e.rsyncLoginGate()
	if inFlight, peak := gate.stats(); inFlight != 0 || peak != overlapSSHLogins {
		t.Fatalf("standalone gate in flight = %d, peak = %d; want 0, %d", inFlight, peak, overlapSSHLogins)
	}
	if e.overlap != nil {
		t.Fatal("standalone login gate created an overlap run")
	}
	d := &Executor{cfg: Config{Transport: "daemon"}}
	if gate := d.rsyncLoginGate(); gate != nil {
		t.Fatal("daemon transport should not gate its local rsync through SSH logins")
	}
}
