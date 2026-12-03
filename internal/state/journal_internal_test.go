package state

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// journalRun returns a valid run with n pending tasks.
func journalRun(id string, n int) *Run {
	r := &Run{
		ID:          id,
		Source:      Source{Path: "/src"},
		Destination: Destination{Host: "h", Path: "/dst"},
		WorkDir:     "/work",
		Config:      Config{Backend: BackendAuto, Verify: VerifySize, Jobs: 4, Streams: 2},
		Status:      StatusRunning,
		CreatedAt:   time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC),
	}
	for i := 0; i < n; i++ {
		r.Tasks = append(r.Tasks, Task{
			Path:     fmt.Sprintf("d%02d/f%05d.dat", i%7, i),
			Size:     int64(i * 13),
			ModTime:  time.Date(2024, 5, 6, 7, 8, 9, i, time.UTC),
			DestSize: -1,
			Backend:  BackendSFTP,
			Status:   StatusPending,
		})
	}
	return r
}

func newJournalStore(t *testing.T) *Store {
	t.Helper()
	s, err := NewStore(filepath.Join(t.TempDir(), "state"))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// logical renders the parts of a run that resume depends on, so states can
// be compared exactly (UpdatedAt is excluded: every save restamps it).
func logical(t *testing.T, r *Run) string {
	t.Helper()
	c := cloneRun(r)
	c.UpdatedAt = time.Time{}
	c.Version = SchemaVersion
	b, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func fileVersion(t *testing.T, path string) int {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var head struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(data, &head); err != nil {
		t.Fatal(err)
	}
	return head.Version
}

// complete marks task i completed the way the executor does: running with
// one attempt, then completed.
func complete(r *Run, i int) {
	r.Tasks[i].Status = StatusCompleted
	r.Tasks[i].Attempts++
	r.Tasks[i].Error = ""
}

var errCrash = errors.New("simulated crash")

func TestJournalRoundTripAndClose(t *testing.T) {
	s := newJournalStore(t)
	r := journalRun("run-rt", 50)
	j, err := s.Journal(r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Save(r); err != nil {
		t.Fatal(err)
	}
	for i := range r.Tasks {
		r.Tasks[i].Status = StatusRunning
		r.Tasks[i].Checkpoint = "/ck/" + r.Tasks[i].Path
		if err := j.Save(r); err != nil {
			t.Fatal(err)
		}
		complete(r, i)
		r.Tasks[i].Checkpoint = ""
		if i%10 == 0 {
			r.Config.Jobs++ // header fields travel in every record
		}
		if err := j.Save(r); err != nil {
			t.Fatal(err)
		}
		got, err := s.Load(r.ID)
		if err != nil {
			t.Fatalf("Load after task %d: %v", i, err)
		}
		if logical(t, got) != logical(t, r) {
			t.Fatalf("Load after task %d differs from memory", i)
		}
	}
	now := time.Now().UTC()
	r.Status, r.FinishedAt = StatusCompleted, &now
	if err := j.Save(r); err != nil {
		t.Fatal(err)
	}
	// While the journal is active the snapshot is version 2, which a
	// binary that understands only version 1 rejects as unsupported.
	if v := fileVersion(t, s.runPath(r.ID)); v != JournalSchemaVersion {
		t.Fatalf("active snapshot version = %d, want %d", v, JournalSchemaVersion)
	}
	if _, err := os.Stat(s.journalPath(r.ID)); err != nil {
		t.Fatalf("journal missing while active: %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	// After Close the run is exactly the historical single-file format.
	if v := fileVersion(t, s.runPath(r.ID)); v != SchemaVersion {
		t.Fatalf("closed snapshot version = %d, want %d", v, SchemaVersion)
	}
	if _, err := os.Stat(s.journalPath(r.ID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("journal still present after Close: %v", err)
	}
	data, err := os.ReadFile(s.runPath(r.ID))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(data, []byte(`"journal"`)) {
		t.Fatal("closed snapshot still names a journal")
	}
	got, err := s.Load(r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if logical(t, got) != logical(t, r) {
		t.Fatal("closed snapshot differs from memory")
	}
	if got.Version != SchemaVersion {
		t.Fatalf("loaded version = %d, want normalized %d", got.Version, SchemaVersion)
	}
}

// TestJournalOldFormatResume: a run written by Store.Save (the historical
// format) loads unchanged, continues through a journal, and a journal left
// beside a later version-1 snapshot is ignored.
func TestJournalOldFormatResume(t *testing.T) {
	s := newJournalStore(t)
	r := journalRun("run-old", 5)
	complete(r, 0)
	if err := s.Save(r); err != nil {
		t.Fatal(err)
	}
	loaded, err := s.Load(r.ID)
	if err != nil {
		t.Fatal(err)
	}
	j, _ := s.Journal(r.ID)
	complete(loaded, 1)
	if err := j.Save(loaded); err != nil {
		t.Fatal(err)
	}
	complete(loaded, 2)
	if err := j.Save(loaded); err != nil {
		t.Fatal(err)
	}
	// Crash: no Close. The new binary replays.
	got, err := s.Load(r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if logical(t, got) != logical(t, loaded) {
		t.Fatal("replayed state differs")
	}
	// A version-1 save (for example LoadAndRecover) supersedes the
	// journal, which must no longer apply.
	got.Tasks[3].Status = StatusFailed
	got.Tasks[3].Error = "x"
	if err := s.Save(got); err != nil {
		t.Fatal(err)
	}
	again, err := s.Load(r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if logical(t, again) != logical(t, got) {
		t.Fatal("stale journal was applied over a version-1 snapshot")
	}
}

// TestJournalTornTail cuts the journal after every byte of the last commit:
// Load never fails, never loses an earlier commit, and yields either the
// state before or after the cut commit.
func TestJournalTornTail(t *testing.T) {
	s := newJournalStore(t)
	r := journalRun("run-torn", 20)
	j, _ := s.Journal(r.ID)
	if err := j.Save(r); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		complete(r, i)
		if err := j.Save(r); err != nil {
			t.Fatal(err)
		}
	}
	before := logical(t, r)
	info, _ := os.Stat(s.journalPath(r.ID))
	cut := info.Size()
	complete(r, 10)
	r.Tasks[11].Status = StatusRunning
	if err := j.Save(r); err != nil {
		t.Fatal(err)
	}
	after := logical(t, r)
	full, err := os.ReadFile(s.journalPath(r.ID))
	if err != nil {
		t.Fatal(err)
	}
	for n := cut; n <= int64(len(full)); n++ {
		if err := os.WriteFile(s.journalPath(r.ID), full[:n], 0o600); err != nil {
			t.Fatal(err)
		}
		got, err := s.Load(r.ID)
		if err != nil {
			t.Fatalf("cut at %d: Load: %v", n, err)
		}
		want := before
		if n == int64(len(full)) {
			want = after
		}
		if logical(t, got) != want {
			t.Fatalf("cut at %d of %d: unexpected state", n, len(full))
		}
	}
	// A flipped byte in the last line is a torn tail too.
	damaged := append([]byte(nil), full...)
	damaged[len(damaged)-5] ^= 0x20
	if err := os.WriteFile(s.journalPath(r.ID), damaged, 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := s.Load(r.ID)
	if err != nil || logical(t, got) != before {
		t.Fatalf("damaged last line: Load = %v, want the state before it", err)
	}
}

// TestJournalCrashBetweenWriteAndFsync: the record reached the file but its
// fsync never returned. The caller was not told it is durable; after the
// crash Load yields either the old or the new state, and the other
// possibility (the bytes never reached the disk) is the torn-tail case.
func TestJournalCrashBetweenWriteAndFsync(t *testing.T) {
	for _, point := range []string{"append", "fsync"} {
		t.Run(point, func(t *testing.T) {
			s := newJournalStore(t)
			r := journalRun("run-crash", 8)
			j, _ := s.Journal(r.ID)
			if err := j.Save(r); err != nil {
				t.Fatal(err)
			}
			complete(r, 0)
			if err := j.Save(r); err != nil {
				t.Fatal(err)
			}
			acked := logical(t, r)
			j.hooks = &journalHooks{at: func(p string) error {
				if p == point {
					return errCrash
				}
				return nil
			}}
			complete(r, 1)
			if err := j.Save(r); !errors.Is(err, errCrash) {
				t.Fatalf("Save = %v, want the crash", err)
			}
			unacked := logical(t, r)
			got, err := s.Load(r.ID)
			if err != nil {
				t.Fatal(err)
			}
			switch logical(t, got) {
			case acked:
				if point == "fsync" {
					t.Fatal("written record was not replayed")
				}
			case unacked:
				if point == "append" {
					t.Fatal("record replayed although it was never written")
				}
			default:
				t.Fatal("state is neither the acknowledged nor the attempted one")
			}
		})
	}
}

// TestJournalCrashMidCompaction stops a compaction at each step. Every
// acknowledged commit survives, whichever step the crash hit.
func TestJournalCrashMidCompaction(t *testing.T) {
	points := []string{"snapshot-rename", "journal-create", "journal-rename"}
	for _, point := range points {
		for _, firstSave := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/first=%v", point, firstSave), func(t *testing.T) {
				s := newJournalStore(t)
				r := journalRun("run-compact", 30)
				// Historical state on disk first, so even a crash in the
				// journal's very first compaction has something to keep.
				complete(r, 29)
				if err := s.Save(r); err != nil {
					t.Fatal(err)
				}
				j, _ := s.Journal(r.ID)
				acked := logical(t, r)
				if !firstSave {
					if err := j.Save(r); err != nil {
						t.Fatal(err)
					}
					for i := 0; i < 10; i++ {
						complete(r, i)
						if err := j.Save(r); err != nil {
							t.Fatal(err)
						}
					}
					acked = logical(t, r)
					// Force the next commit to compact.
					j.minCompact = 0
					j.snapSize = 0
				}
				crashed := false
				j.hooks = &journalHooks{at: func(p string) error {
					if p == point && !crashed {
						crashed = true
						return errCrash
					}
					return nil
				}}
				complete(r, 20)
				err := j.Save(r)
				if !crashed {
					t.Fatalf("the commit never reached %s", point)
				}
				attempted := logical(t, r)
				got, lerr := s.Load(r.ID)
				if lerr != nil {
					t.Fatalf("Load after crash: %v", lerr)
				}
				state := logical(t, got)
				if firstSave {
					// The full snapshot is the commit itself.
					if !errors.Is(err, errCrash) {
						t.Fatalf("Save = %v, want the crash", err)
					}
					if state != acked && state != attempted {
						t.Fatal("state is neither acknowledged nor attempted")
					}
					if point == "snapshot-rename" && state != acked {
						t.Fatal("unrenamed snapshot was used")
					}
					return
				}
				// A threshold compaction runs after the record is durable:
				// the commit is acknowledged and must survive the crash.
				if err != nil {
					t.Fatalf("Save = %v; a failed compaction must not fail a durable commit", err)
				}
				if state != attempted {
					t.Fatal("acknowledged commit lost by a crash during compaction")
				}
			})
		}
	}
}

// TestJournalFailureRecovers: an fsync failure after the bytes were
// written fails the commit (and everything staged behind it); the next
// commit moves to a new snapshot generation, so the stray bytes are never
// replayed and disk converges to memory.
func TestJournalFailureRecovers(t *testing.T) {
	s := newJournalStore(t)
	r := journalRun("run-fail", 6)
	j, _ := s.Journal(r.ID)
	if err := j.Save(r); err != nil {
		t.Fatal(err)
	}
	injected := errors.New("injected fsync failure")
	var fail atomic.Bool
	fail.Store(true)
	j.hooks = &journalHooks{at: func(p string) error {
		if p == "fsync" && fail.Load() {
			return injected
		}
		return nil
	}}
	prev := r.Tasks[0]
	complete(r, 0)
	if err := j.Save(r); !errors.Is(err, injected) {
		t.Fatalf("Save = %v, want the injected failure", err)
	}
	// The caller rolls back, as the executor does.
	r.Tasks[0] = prev
	fail.Store(false)
	complete(r, 1)
	if err := j.Save(r); err != nil {
		t.Fatalf("Save after failure: %v", err)
	}
	if v := fileVersion(t, s.runPath(r.ID)); v != JournalSchemaVersion {
		t.Fatalf("snapshot version = %d", v)
	}
	got, err := s.Load(r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if logical(t, got) != logical(t, r) {
		t.Fatal("disk differs from memory after recovery")
	}
	if got.Tasks[0].Status != StatusPending {
		t.Fatalf("rolled-back task replayed as %s", got.Tasks[0].Status)
	}
}

// TestJournalReplayStopsAtFirstDamage: a damaged line ends replay even if
// valid lines follow, while a checksummed record that does not apply is
// reported as corruption.
func TestJournalReplayStopsAtFirstDamage(t *testing.T) {
	s := newJournalStore(t)
	r := journalRun("run-damage", 4)
	j, _ := s.Journal(r.ID)
	if err := j.Save(r); err != nil {
		t.Fatal(err)
	}
	complete(r, 0)
	if err := j.Save(r); err != nil {
		t.Fatal(err)
	}
	afterFirst := logical(t, r)
	complete(r, 1)
	if err := j.Save(r); err != nil {
		t.Fatal(err)
	}
	complete(r, 2)
	if err := j.Save(r); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(s.journalPath(r.ID))
	lines := strings.SplitAfter(string(data), "\n")
	// lines: header, rec1, rec2, rec3, "" — damage rec2.
	lines[2] = "00000000 " + lines[2][9:]
	if err := os.WriteFile(s.journalPath(r.ID), []byte(strings.Join(lines, "")), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := s.Load(r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if logical(t, got) != afterFirst {
		t.Fatal("replay continued past a damaged line")
	}

	bad, _ := encodeLine(journalRecord{Seq: 1, Run: headerCopy(r), Tasks: []journalTask{{Index: 99, Task: r.Tasks[0]}}})
	if err := os.WriteFile(s.journalPath(r.ID), []byte(lines[0]+string(bad)), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Load(r.ID); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Load with an out-of-range record = %v, want ErrCorrupt", err)
	}
	if err := os.WriteFile(s.journalPath(r.ID), []byte("garbage\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Load(r.ID); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Load with a damaged header = %v, want ErrCorrupt", err)
	}
}

// TestJournalGroupCommit: concurrent completions share fsyncs, every caller
// returns only after its own change is durable, and the final state is
// exact. Run with -race.
func TestJournalGroupCommit(t *testing.T) {
	s := newJournalStore(t)
	const workers, perWorker = 16, 40
	r := journalRun("run-group", workers*perWorker)
	j, _ := s.Journal(r.ID)
	var mu sync.Mutex // the executor's runMu
	if err := j.Save(r); err != nil {
		t.Fatal(err)
	}
	var fsyncs atomic.Int64
	var durableMu sync.Mutex
	durableSeen := map[int]bool{}
	j.hooks = &journalHooks{at: func(p string) error {
		if p == "fsync" {
			fsyncs.Add(1)
		}
		return nil
	}}
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for k := 0; k < perWorker; k++ {
				i := w*perWorker + k
				mu.Lock()
				complete(r, i)
				wait := j.Stage(r)
				mu.Unlock()
				if err := wait(); err != nil {
					errs <- err
					return
				}
				// Durable means a fresh reader sees it right now.
				got, err := s.Load(r.ID)
				if err != nil {
					errs <- err
					return
				}
				if got.Tasks[i].Status != StatusCompleted {
					errs <- fmt.Errorf("task %d acknowledged but not on disk", i)
					return
				}
				durableMu.Lock()
				durableSeen[i] = true
				durableMu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if n := fsyncs.Load(); n >= workers*perWorker {
		t.Logf("fsyncs = %d for %d commits (no grouping happened on this host)", n, workers*perWorker)
	} else {
		t.Logf("fsyncs = %d for %d commits", n, workers*perWorker)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := s.Load(r.ID)
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if logical(t, got) != logical(t, r) {
		t.Fatal("final state differs")
	}
}

// TestJournalRandomCrash replays random transition sequences with random
// compaction thresholds, crashes inside the last commit's journal line, and
// checks what resume relies on: every acknowledged commit before the cut
// survives, the cut commit is either fully applied or not at all, and
// nothing is completed that was not staged as completed.
func TestJournalRandomCrash(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	for iter := 0; iter < 60; iter++ {
		s := newJournalStore(t)
		r := journalRun(fmt.Sprintf("run-rand-%d", iter), 25)
		j, _ := s.Journal(r.ID)
		j.minCompact = int64(rnd.Intn(6000)) // exercise compactions too
		if err := j.Save(r); err != nil {
			t.Fatal(err)
		}
		staged := map[int]bool{}
		var prev string
		steps := 1 + rnd.Intn(60)
		for step := 0; step < steps; step++ {
			prev = logical(t, r)
			for n := 1 + rnd.Intn(3); n > 0; n-- {
				i := rnd.Intn(len(r.Tasks))
				switch r.Tasks[i].Status {
				case StatusPending, StatusFailed:
					r.Tasks[i].Status = StatusRunning
					r.Tasks[i].Attempts++
				case StatusRunning:
					if rnd.Intn(4) == 0 {
						r.Tasks[i].Status = StatusFailed
						r.Tasks[i].Error = "boom"
					} else {
						r.Tasks[i].Status = StatusCompleted
						staged[i] = true
					}
				}
			}
			if err := j.Save(r); err != nil {
				t.Fatal(err)
			}
		}
		final := logical(t, r)
		data, err := os.ReadFile(s.journalPath(r.ID))
		if err != nil {
			t.Fatal(err)
		}
		lastLine := bytes.LastIndexByte(data[:len(data)-1], '\n') + 1
		cut := len(data)
		if lastLine > 0 { // not just the header: the last line is the last commit
			cut = lastLine + rnd.Intn(len(data)-lastLine+1)
		}
		if err := os.WriteFile(s.journalPath(r.ID), data[:cut], 0o600); err != nil {
			t.Fatal(err)
		}
		got, err := s.Load(r.ID)
		if err != nil {
			t.Fatalf("iter %d: Load: %v", iter, err)
		}
		want := final
		if cut < len(data) {
			want = prev
		}
		if logical(t, got) != want {
			t.Fatalf("iter %d: cut %d/%d: state is not the expected commit", iter, cut, len(data))
		}
		for k := range got.Tasks {
			if got.Tasks[k].Status == StatusCompleted && !staged[k] {
				t.Fatalf("iter %d: task %d completed but never staged as completed", iter, k)
			}
		}
	}
}

// TestJournalSnapshotReplacedByAnotherWriter: when something else rewrites
// the snapshot (another process's LoadAndRecover, which lists every run),
// the journal notices and writes a new generation instead of appending
// records that the replaced snapshot no longer reads.
func TestJournalSnapshotReplacedByAnotherWriter(t *testing.T) {
	s := newJournalStore(t)
	r := journalRun("run-replaced", 5)
	r.Tasks[0].Status = StatusRunning
	j, _ := s.Journal(r.ID)
	if err := j.Save(r); err != nil {
		t.Fatal(err)
	}
	_, other, err := s.LoadAndRecover(r.ID)
	if err != nil || !other {
		t.Fatalf("LoadAndRecover = %v, %v; want a recovery save", other, err)
	}
	complete(r, 0)
	complete(r, 1)
	if err := j.Save(r); err != nil {
		t.Fatal(err)
	}
	got, err := s.Load(r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if logical(t, got) != logical(t, r) {
		t.Fatal("commit after a replaced snapshot was lost")
	}
}
