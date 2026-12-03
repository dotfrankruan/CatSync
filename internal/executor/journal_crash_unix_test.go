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
	"testing"

	"github.com/dotfrankruan/CatSync/internal/state"
	"github.com/dotfrankruan/CatSync/internal/testutil/mockexec"
)

// crashFiles is a mixed tree: small files for the native-small stage and
// one large file for native-large, so overlapping stages commit
// concurrently.
var crashFiles = map[string]int{
	"a.txt":       100,
	"b.txt":       200,
	"n/c.txt":     300,
	"n/d.txt":     400,
	"n/m/e.txt":   500,
	"big/big.bin": 4096,
}

func crashHarness(t *testing.T) (*harness, Config) {
	t.Helper()
	h := newHarness(t)
	var recs []string
	for rel, size := range crashFiles {
		h.writeRandomSrc(rel, size)
		recs = append(recs, h.newFileRecord(rel))
	}
	h.scriptSSHFreshDest(h.writeManifest("post", manifestContent(recs...)))
	cfg := noRsyncConfig(h)
	// Verification would read the scripted manifest; the test checks the
	// destination itself instead.
	cfg.Verify = state.VerifyNone
	return h, cfg
}

// scriptSSHActualDest makes later manifest calls describe what really is in
// remoteDir, so resume reconciliation sees the true destination.
func (h *harness) scriptSSHActualDest() {
	h.t.Helper()
	var recs []string
	for rel := range crashFiles {
		fi, err := os.Stat(filepath.Join(h.remoteDir, filepath.FromSlash(rel)))
		if err != nil {
			continue
		}
		recs = append(recs, manifestRecord(rel, fi.Size(), fi.ModTime()))
	}
	h.resetScriptCounters("ssh")
	h.writeScript("ssh", "match=if [ -d\nstdout_file="+h.writeManifest("actual", manifestContent(recs...))+"\n---\nmatch=mkdir -p\nexit=0\n")
}

type taskView struct {
	Status     state.Status
	Attempts   int
	Checkpoint string
	Backend    state.Backend
}

func viewTasks(r *state.Run) map[string]taskView {
	out := make(map[string]taskView, len(r.Tasks))
	for _, t := range r.Tasks {
		out[t.Path] = taskView{t.Status, t.Attempts, t.Checkpoint, t.Backend}
	}
	return out
}

// crashAfter makes every save after the first k fail without staging
// anything and skips the final compaction, freezing the state directory
// exactly as a process killed right after its k-th durable save would
// leave it. snaps[i] is the run as staged by save i (1-based).
func crashAfter(e *Executor, k int, snaps map[int]map[string]taskView) {
	e.skipJournalClose = true
	orig := e.saveFn
	n := 0
	e.saveFn = func(r *state.Run) func() error {
		// saveFn runs under runMu, so n and snaps need no other lock.
		n++
		if n > k {
			return func() error { return errors.New("simulated crash: process is gone") }
		}
		snaps[n] = viewTasks(r)
		return orig(r)
	}
}

// TestCrashAtEverySaveResumes kills a run after each of its durable saves
// in turn, optionally tears the journal's last record as a crash mid-write
// would, and checks the recovery contract: the loaded state is exactly the
// last commit that survived (no acknowledged completion lost), every task
// recorded completed really is at the destination, and resume finishes the
// run with the destination equal to the source.
func TestCrashAtEverySaveResumes(t *testing.T) {
	if !mockexec.SFTPServerAvailable() {
		t.Skip("real sftp-server is unavailable")
	}
	// A clean run counts the saves.
	h0, cfg0 := crashHarness(t)
	counted := map[int]map[string]taskView{}
	if _, err := syncWith(context.Background(), cfg0, func(e *Executor) { crashAfter(e, 1<<30, counted) }); err != nil {
		t.Fatalf("clean run: %v", err)
	}
	h0.assertSrcEqualsRemote(crashFileNames()...)
	total := len(counted)
	if total < len(crashFiles)*2 {
		t.Fatalf("clean run made only %d saves", total)
	}
	for k := 1; k < total; k++ {
		for _, torn := range []bool{false, true} {
			t.Run(fmt.Sprintf("after=%d/torn=%v", k, torn), func(t *testing.T) {
				h, cfg := crashHarness(t)
				snaps := map[int]map[string]taskView{}
				run, err := syncWith(context.Background(), cfg, func(e *Executor) { crashAfter(e, k, snaps) })
				if err == nil {
					t.Fatal("run with a crash reported success")
				}
				store, err := state.NewStore(h.stateDir)
				if err != nil {
					t.Fatal(err)
				}
				want := snaps[k]
				if torn {
					if k == 1 {
						t.Skip("save 1 is a snapshot, not a journal record")
					}
					tearLastRecord(t, filepath.Join(h.stateDir, run.ID+".journal"))
					want = snaps[k-1]
				}
				loaded, err := store.Load(run.ID)
				if err != nil {
					t.Fatalf("Load after crash: %v", err)
				}
				got := viewTasks(loaded)
				for path, w := range want {
					if got[path] != w {
						t.Errorf("%s after crash = %+v, want the last durable commit's %+v", path, got[path], w)
					}
				}
				for path, v := range got {
					if v.Status != state.StatusCompleted {
						continue
					}
					src, _ := os.ReadFile(filepath.Join(h.src, filepath.FromSlash(path)))
					dst, derr := os.ReadFile(filepath.Join(h.remoteDir, filepath.FromSlash(path)))
					if derr != nil || !bytes.Equal(src, dst) {
						t.Errorf("%s is recorded completed but the destination does not hold it (%v)", path, derr)
					}
				}

				h.scriptSSHActualDest()
				resumed, err := Resume(context.Background(), Config{StateDir: h.stateDir, Programs: cfg.Programs, Env: cfg.Env}, run.ID)
				if !loaded.Resumable() {
					// Every task was durably completed before the crash
					// (only the run's own terminal save was lost), so
					// there is nothing to resume and nothing was lost.
					if !errors.Is(err, ErrNotResumable) {
						t.Fatalf("Resume of a run with every task completed = %v, want ErrNotResumable", err)
					}
					h.assertSrcEqualsRemote(crashFileNames()...)
					return
				}
				if err != nil {
					t.Fatalf("Resume: %v", err)
				}
				if resumed.Status != state.StatusCompleted {
					t.Fatalf("resumed run = %s (%q)", resumed.Status, resumed.Error)
				}
				h.assertSrcEqualsRemote(crashFileNames()...)
				// The finished resume leaves the historical format.
				if _, err := os.Stat(filepath.Join(h.stateDir, run.ID+".journal")); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("journal left after a clean resume: %v", err)
				}
				data, err := os.ReadFile(filepath.Join(h.stateDir, run.ID+".json"))
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Contains(data, []byte(`"version": 1,`)) {
					t.Errorf("final snapshot is not version 1")
				}
			})
		}
	}
}

func crashFileNames() []string {
	var names []string
	for rel := range crashFiles {
		names = append(names, rel)
	}
	return names
}

// tearLastRecord cuts the journal's last line in half, as a crash during
// its write would.
func tearLastRecord(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	body := strings.TrimSuffix(string(data), "\n")
	last := strings.LastIndexByte(body, '\n') + 1
	if last == 0 {
		t.Fatal("journal holds no record to tear")
	}
	cut := last + (len(body)-last)/2
	if err := os.WriteFile(path, data[:cut], 0o600); err != nil {
		t.Fatal(err)
	}
}
