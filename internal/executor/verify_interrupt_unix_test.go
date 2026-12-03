//go:build unix

package executor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/state"
	"github.com/dotfrankruan/CatSync/internal/testutil/mockexec"
)

// interruptBound is how long a cancelled run may take to return. It covers
// the one bounded post-publish temp removal (tempCleanupTimeout) plus a
// process group's grace period, with headroom for a loaded test host. A run
// that ignores the cancellation goes on for the whole tree instead.
const interruptBound = 15 * time.Second

// lateInterruptFixture is a tree of small native (SFTP) files copied to the
// real local sftp-server with a verification stage.
type lateInterruptFixture struct {
	h     *harness
	cfg   Config
	names []string
}

func newLateInterruptFixture(t *testing.T, files int, verify string) *lateInterruptFixture {
	t.Helper()
	if !mockexec.SFTPServerAvailable() {
		t.Skip("real sftp-server is unavailable")
	}
	h := newHarness(t)
	rng := rand.New(rand.NewSource(int64(files)))
	var recs []string
	var names []string
	for i := 0; i < files; i++ {
		name := fmt.Sprintf("d%d/f%02d.bin", i%3, i)
		p := filepath.Join(h.src, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		data := make([]byte, 200+rng.Intn(600))
		rng.Read(data)
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
		recs = append(recs, h.newFileRecord(name))
	}
	// Planning sees a fresh destination; every later manifest (verification
	// and resume reconciliation) reports the transferred tree.
	h.scriptSSHFreshDest(h.writeManifest("post", manifestContent(recs...)))
	cfg := noRsyncConfig(h)
	cfg.Verify = verify
	cfg.Jobs = 2
	return &lateInterruptFixture{h: h, cfg: cfg, names: names}
}

// interruptedRun runs Sync with prepare and calls the returned cancel when
// trigger fires, then checks the run returned promptly as interrupted:
// failed with the interruption note (resumable), never completed, no task
// failed, and no subprocess left behind.
func (f *lateInterruptFixture) interruptedRun(t *testing.T, ctx context.Context, cancelAt <-chan struct{}, cancel context.CancelFunc, prepare func(*Executor)) *state.Run {
	t.Helper()
	var out synchronizedBuffer
	f.cfg.Stdout, f.cfg.Stderr = &out, &out
	type result struct {
		run *state.Run
		err error
	}
	done := make(chan result, 1)
	go func() {
		run, err := syncWith(ctx, f.cfg, prepare)
		done <- result{run, err}
	}()
	var cancelled time.Time
	select {
	case <-cancelAt:
		cancelled = time.Now()
		cancel()
	case r := <-done:
		t.Fatalf("run finished before the interrupt point: %v (status %s)\n%s", r.err, statusOf(r.run), out.String())
	case <-time.After(60 * time.Second):
		t.Fatalf("interrupt point never reached\n%s", out.String())
	}
	var r result
	select {
	case r = <-done:
	case <-time.After(interruptBound + 60*time.Second):
		t.Fatalf("run did not return after the interrupt\n%s", out.String())
	}
	if took := time.Since(cancelled); took > interruptBound {
		t.Errorf("run returned %v after the interrupt, want at most %v", took, interruptBound)
	}
	if r.err == nil || !errors.Is(r.err, context.Canceled) {
		t.Fatalf("Sync = %v, want an error wrapping context.Canceled\n%s", r.err, out.String())
	}
	if !strings.Contains(r.err.Error(), "verification") {
		t.Errorf("error %q does not name the verification stage", r.err)
	}
	f.checkInterrupted(t, r.run)
	f.checkNoProcesses(t)
	return r.run
}

func statusOf(r *state.Run) state.Status {
	if r == nil {
		return ""
	}
	return r.Status
}

// checkInterrupted asserts the in-memory and the durable run are the
// resumable interrupted form.
func (f *lateInterruptFixture) checkInterrupted(t *testing.T, run *state.Run) {
	t.Helper()
	if run == nil {
		t.Fatal("no run returned")
	}
	store, err := state.NewStore(f.h.stateDir)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := store.Load(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range []*state.Run{run, loaded} {
		if r.Status != state.StatusFailed || !strings.Contains(r.Error, "interrupted") {
			t.Errorf("run = %s (%q), want failed with the interruption note", r.Status, r.Error)
		}
		if r.FinishedAt != nil {
			t.Errorf("interrupted run has FinishedAt %v", r.FinishedAt)
		}
		if !r.Resumable() {
			t.Error("interrupted run is not resumable")
		}
		pending := 0
		for _, task := range r.Tasks {
			switch task.Status {
			case state.StatusCompleted:
			case state.StatusPending:
				pending++
				if !strings.Contains(task.Error, "interrupted") {
					t.Errorf("task %s error = %q, want the interruption note", task.Path, task.Error)
				}
			default:
				t.Errorf("task %s = %s (%q) after the interrupt, want completed or pending", task.Path, task.Status, task.Error)
			}
		}
		if pending == 0 {
			t.Error("no task left pending: the interrupt was ignored or turned into failures")
		}
	}
}

// checkNoProcesses asserts every mock subprocess the run started is gone.
func (f *lateInterruptFixture) checkNoProcesses(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for _, inv := range f.h.invocations() {
		for mockexec.ProcessAlive(inv.PID) == nil {
			if time.Now().After(deadline) {
				t.Errorf("%s pid %d (%q) outlived the interrupted run", inv.Tool, inv.PID, inv.Args)
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

// resumeAndCheck resumes the run and checks it completes, verifies every
// task that was not completed yet, and leaves a byte-exact destination with
// no temporary objects or checkpoints.
func (f *lateInterruptFixture) resumeAndCheck(t *testing.T, run *state.Run, env []string, wantLog string) {
	t.Helper()
	unverified := 0
	for _, task := range run.Tasks {
		if task.Status != state.StatusCompleted {
			unverified++
		}
	}
	var out synchronizedBuffer
	run2, err := Resume(context.Background(), Config{
		StateDir: f.h.stateDir, Programs: f.cfg.Programs, Env: env,
		Stdout: &out, Stderr: &out,
	}, run.ID)
	if err != nil {
		t.Fatalf("Resume: %v\n%s", err, out.String())
	}
	if run2.Status != state.StatusCompleted {
		t.Fatalf("resumed run = %s (%q), want completed", run2.Status, run2.Error)
	}
	for _, task := range run2.Tasks {
		if task.Status != state.StatusCompleted || task.Checkpoint != "" {
			t.Errorf("resumed task %s = %s checkpoint %q", task.Path, task.Status, task.Checkpoint)
		}
	}
	if want := fmt.Sprintf(wantLog, unverified); !strings.Contains(out.String(), want) {
		t.Errorf("resume output lacks %q: verification was not redone\n%s", want, out.String())
	}
	for _, name := range f.names {
		want, err := os.ReadFile(filepath.Join(f.h.src, filepath.FromSlash(name)))
		if err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(filepath.Join(f.h.remoteDir, filepath.FromSlash(name)))
		if err != nil {
			t.Fatalf("%s missing after resume: %v", name, err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("%s differs after resume", name)
		}
	}
	err = filepath.Walk(f.h.remoteDir, func(p string, fi os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if strings.HasPrefix(fi.Name(), ".catsync-tmp-") {
			t.Errorf("temporary object left behind: %s", p)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	ckpts, _ := filepath.Glob(filepath.Join(f.h.stateDir, "checkpoints", "*", "*"))
	if len(ckpts) != 0 {
		t.Errorf("checkpoint files left behind: %v", ckpts)
	}
	f.checkNoProcesses(t)
}

// cancelOnVerificationSave returns a prepare hook that closes the returned
// channel at the nth state save made after the verification stage started,
// that is in the middle of the per-file completion loop.
func cancelOnVerificationSave(nth int) (func(*Executor), <-chan struct{}) {
	reached := make(chan struct{})
	var once sync.Once
	return func(e *Executor) {
		var mu sync.Mutex
		inVerify, saves := false, 0
		prev := e.stageHook
		e.stageHook = func(stage, event string) {
			if prev != nil {
				prev(stage, event)
			}
			if stage == "verification" && event == "start" {
				mu.Lock()
				inVerify = true
				mu.Unlock()
			}
		}
		store := e.store
		e.saveFn = func(r *state.Run) error {
			err := store.Save(r)
			mu.Lock()
			hit := false
			if inVerify {
				saves++
				hit = saves == nth
			}
			mu.Unlock()
			if hit {
				once.Do(func() { close(reached) })
				// Let the cancellation land before the loop goes on, as a
				// signal arriving during this save would.
				time.Sleep(50 * time.Millisecond)
			}
			return err
		}
	}, reached
}

// TestVerifyInterruptDuringCompletionLoop: a cancellation while the
// verification stage records its per-file results (the long part of
// verifying a large tree: one state save and one temp removal per file)
// stops the stage, leaves the unverified files resumable, and the resume
// verifies them again and completes byte-exact.
func TestVerifyInterruptDuringCompletionLoop(t *testing.T) {
	for _, tc := range []struct {
		verify string
		env    []string
		log    string
	}{
		{state.VerifySize, nil, "verify: size check of %d file(s)"},
		{state.VerifySHA256, []string{mockexec.EnvSSHHashTool + "=sha256sum"}, "verify: SHA-256 content check of %d file(s)"},
	} {
		t.Run(tc.verify, func(t *testing.T) {
			if tc.verify == state.VerifySHA256 {
				if _, err := exec.LookPath("sha256sum"); err != nil {
					t.Skip("sha256sum unavailable on test host")
				}
			}
			f := newLateInterruptFixture(t, 10, tc.verify)
			f.cfg.Env = f.h.nativeEnv(tc.env...)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			prepare, reached := cancelOnVerificationSave(3)
			run := f.interruptedRun(t, ctx, reached, cancel, prepare)
			f.resumeAndCheck(t, run, f.h.nativeEnv(tc.env...), tc.log)
		})
	}
}

// slowHashEnv installs a fake sha256sum first on PATH. While the slow
// marker exists it records its pid and hangs; otherwise it runs the real
// utility.
func slowHashEnv(t *testing.T, h *harness) (env []string, pidFile, slowMarker string) {
	t.Helper()
	real, err := exec.LookPath("sha256sum")
	if err != nil {
		t.Skip("sha256sum unavailable on test host")
	}
	dir := t.TempDir()
	pidFile = filepath.Join(dir, "hash.pid")
	slowMarker = filepath.Join(dir, "slow")
	if err := os.WriteFile(slowMarker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	script := fmt.Sprintf("#!/bin/sh\nif [ -f '%s' ]; then echo $$ > '%s.tmp'; mv '%s.tmp' '%s'; exec sleep 60; fi\nexec '%s' \"$@\"\n",
		slowMarker, pidFile, pidFile, pidFile, real)
	bin := filepath.Join(dir, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, "sha256sum"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return h.nativeEnv(mockexec.EnvSSHHashTool+"=sha256sum", "PATH="+bin+":"+os.Getenv("PATH")), pidFile, slowMarker
}

// TestVerifyInterruptDuringRemoteHash: a cancellation while a remote SHA-256
// batch runs kills the hash helper, returns promptly, and leaves the files
// resumable rather than failed by a "context canceled" verification error.
func TestVerifyInterruptDuringRemoteHash(t *testing.T) {
	f := newLateInterruptFixture(t, 10, state.VerifySHA256)
	env, pidFile, slow := slowHashEnv(t, f.h)
	f.cfg.Env = env
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reached := make(chan struct{})
	go func() {
		defer close(reached)
		for {
			if _, err := os.Stat(pidFile); err == nil {
				return
			}
			if ctx.Err() != nil {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	run := f.interruptedRun(t, ctx, reached, cancel, nil)
	data, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		t.Fatal(err)
	}
	if mockexec.ProcessAlive(pid) == nil {
		t.Errorf("remote hash helper %d survived the interrupt", pid)
	}
	for _, task := range run.Tasks {
		if task.Status != state.StatusPending {
			t.Errorf("task %s = %s (%q), want pending: none was verified", task.Path, task.Status, task.Error)
		}
	}
	if err := os.Remove(slow); err != nil {
		t.Fatal(err)
	}
	f.resumeAndCheck(t, run, env, "verify: SHA-256 content check of %d file(s)")
}
