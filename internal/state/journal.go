package state

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

// Incremental persistence.
//
// Saving the whole run document after every task transition costs O(tasks)
// bytes and one fsync per transition, which is quadratic over a run. A
// Journal keeps the same durability contract at O(changes) cost:
//
//   - <id>.json is a snapshot. While a journal is active the snapshot has
//     schema version JournalSchemaVersion and names a random journal
//     generation; a version-SchemaVersion snapshot never has a journal.
//   - <id>.journal starts with a header line naming its generation and then
//     holds one record per commit: the run header plus every task that
//     changed since the previous record. Every line carries a CRC-32C.
//   - Load replays the journal over the snapshot when the generations match.
//     A journal whose generation differs from the snapshot's is stale and
//     ignored: it was fully folded into the snapshot before the snapshot
//     moved to a new generation.
//   - Replay stops at the first damaged line (a torn tail). Only a commit
//     whose bytes were all written and fsynced was acknowledged, so a tail
//     that a crash cut short was never reported durable to anyone.
//
// Commits are grouped: Stage captures a change under the caller's lock and
// the returned wait function makes it durable with the lock released. The
// first waiter becomes the leader and writes and fsyncs every queued record
// at once; waiters that arrive during that fsync are committed together by
// the next leader. A wait never returns success before its own record (and
// every record staged before it) is durable.
//
// Compaction folds the journal into a fresh snapshot with a new generation
// once the journal outgrows the snapshot, so total bytes written stay linear
// in the number of changes. Close writes a final version-SchemaVersion
// snapshot and removes the journal, so a cleanly finished process leaves
// exactly the historical single-file format behind.

// JournalSchemaVersion marks a snapshot that must be read together with its
// journal. Binaries that only understand SchemaVersion reject it with an
// unsupported-version error instead of resuming from stale state.
const JournalSchemaVersion = 2

const (
	journalExt = ".journal"
	// journalFormat is the header's format number.
	journalFormat = 1
	// minCompactBytes is the journal size below which compaction never
	// runs; above it the journal is compacted once it exceeds
	// compactFactor times the last snapshot.
	minCompactBytes = 1 << 20
	compactFactor   = 2
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// journalRef is the snapshot's pointer to its journal generation.
type journalRef struct {
	Generation string `json:"generation"`
}

// snapshotDoc is a version-JournalSchemaVersion snapshot: the run document
// plus its journal reference.
type snapshotDoc struct {
	Run
	Journal *journalRef `json:"journal"`
}

// journalHeader is the first line of a journal file.
type journalHeader struct {
	Format     int    `json:"catsync_journal"`
	Run        string `json:"run"`
	Generation string `json:"generation"`
}

// journalTask is one changed task in a record.
type journalTask struct {
	Index int  `json:"i"`
	Task  Task `json:"task"`
}

// journalRecord is one committed change: the complete run header (Tasks
// is always null) and every task that changed since the previous record.
type journalRecord struct {
	Seq   uint64        `json:"seq"`
	Run   *Run          `json:"run"`
	Tasks []journalTask `json:"tasks,omitempty"`
}

// journalPath maps a run ID to its journal. Like runPath, callers validate
// the ID first.
func (s *Store) journalPath(id string) string {
	return filepath.Join(s.dir, id+journalExt)
}

func newGeneration() (string, error) {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("state: generate journal generation: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// encodeLine renders one checksummed journal line: eight hex digits of the
// payload's CRC-32C, a space, the JSON payload, and a newline.
func encodeLine(v any) ([]byte, error) {
	payload, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	line := make([]byte, 0, len(payload)+10)
	line = append(line, fmt.Sprintf("%08x ", crc32.Checksum(payload, crcTable))...)
	line = append(line, payload...)
	return append(line, '\n'), nil
}

// decodeLine verifies one journal line (without its newline) and returns
// its payload; ok is false for a damaged or torn line.
func decodeLine(line []byte) ([]byte, bool) {
	if len(line) < 10 || line[8] != ' ' {
		return nil, false
	}
	want, err := strconv.ParseUint(string(line[:8]), 16, 32)
	if err != nil {
		return nil, false
	}
	payload := line[9:]
	if crc32.Checksum(payload, crcTable) != uint32(want) {
		return nil, false
	}
	return payload, true
}

// replayJournal applies the journal of generation gen to r. A missing or
// stale journal applies nothing; replay stops at the first damaged line.
// A line that verifies but cannot apply is corruption.
func (s *Store) replayJournal(r *Run, gen string) error {
	data, err := os.ReadFile(s.journalPath(r.ID))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("state: read journal of run %s: %w", r.ID, err)
	}
	if len(data) == 0 {
		return fmt.Errorf("%w: %s: empty journal", ErrCorrupt, r.ID)
	}
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 0, 64*1024), len(data)+1)
	first := true
	var seq uint64
	consumed := 0
	for sc.Scan() {
		line := sc.Bytes()
		consumed += len(line) + 1
		if consumed > len(data) {
			// The last line has no newline: its write was cut short.
			if first {
				return fmt.Errorf("%w: %s: damaged journal header", ErrCorrupt, r.ID)
			}
			break
		}
		payload, ok := decodeLine(line)
		if !ok {
			if first {
				// The header is written atomically before any record,
				// so a damaged header is corruption, not a torn tail.
				return fmt.Errorf("%w: %s: damaged journal header", ErrCorrupt, r.ID)
			}
			break
		}
		if first {
			first = false
			var h journalHeader
			if err := json.Unmarshal(payload, &h); err != nil || h.Format != journalFormat {
				return fmt.Errorf("%w: %s: unrecognized journal header", ErrCorrupt, r.ID)
			}
			if h.Run != r.ID {
				return fmt.Errorf("%w: %s: journal belongs to run %s", ErrCorrupt, r.ID, h.Run)
			}
			if h.Generation != gen {
				// Stale: already folded into this snapshot.
				return nil
			}
			continue
		}
		dec := json.NewDecoder(bytes.NewReader(payload))
		dec.DisallowUnknownFields()
		var rec journalRecord
		if err := dec.Decode(&rec); err != nil {
			return fmt.Errorf("%w: %s: journal record after seq %d: %v", ErrCorrupt, r.ID, seq, err)
		}
		if rec.Seq != seq+1 {
			// Not the next commit of this generation: treat like a torn tail.
			break
		}
		if err := applyRecord(r, &rec); err != nil {
			return fmt.Errorf("%w: %s: journal record %d: %v", ErrCorrupt, r.ID, rec.Seq, err)
		}
		seq = rec.Seq
	}
	return nil
}

// applyRecord replaces r's header with the record's and sets every changed
// task.
func applyRecord(r *Run, rec *journalRecord) error {
	if rec.Run == nil {
		return errors.New("record has no run header")
	}
	if rec.Run.ID != r.ID {
		return fmt.Errorf("record names run %s", rec.Run.ID)
	}
	for _, jt := range rec.Tasks {
		if jt.Index < 0 || jt.Index >= len(r.Tasks) {
			return fmt.Errorf("task index %d is outside 0..%d", jt.Index, len(r.Tasks)-1)
		}
	}
	tasks := r.Tasks
	*r = *rec.Run
	r.Tasks = tasks
	for _, jt := range rec.Tasks {
		r.Tasks[jt.Index] = jt.Task
	}
	return nil
}

// headerCopy returns r without its tasks, deep enough that later changes to
// r do not alias it.
func headerCopy(r *Run) *Run {
	h := *r
	h.Tasks = nil
	if r.FinishedAt != nil {
		t := *r.FinishedAt
		h.FinishedAt = &t
	}
	return &h
}

func cloneRun(r *Run) *Run {
	c := headerCopy(r)
	c.Tasks = append([]Task(nil), r.Tasks...)
	return c
}

// journalPending is one staged change waiting to become durable.
type journalPending struct {
	full   *Run // non-nil: the complete run (first save, or after a failure)
	header *Run
	tasks  []journalTask
	done   chan error
}

// journalHooks lets tests stop a commit at a chosen point, simulating a
// crash: the named step returns an error and nothing after it runs.
type journalHooks struct {
	at func(point string) error
}

func (h *journalHooks) hit(point string) error {
	if h == nil || h.at == nil {
		return nil
	}
	return h.at(point)
}

// Journal persists one run incrementally with group commit. Create it with
// Store.Journal. Stage may be called concurrently provided the caller holds
// whatever lock guards the run; the returned wait functions may run
// concurrently with each other and with Stage.
type Journal struct {
	store *Store
	id    string
	hooks *journalHooks

	mu     sync.Mutex // guards staged and queue
	staged *Run       // state as of the last staged change; nil forces a full save
	queue  []*journalPending

	commitMu sync.Mutex // held by the commit leader; guards the fields below
	durable  *Run       // state as of the last durable commit
	f        *os.File   // open journal of generation gen; nil forces compaction
	gen      string
	seq      uint64
	size     int64       // bytes in the journal file
	snapSize int64       // bytes in the last snapshot
	snapFile os.FileInfo // the snapshot this journal extends
	// minCompact is the journal size below which compaction never runs
	// (minCompactBytes; tests lower it).
	minCompact int64
}

// Journal returns an incremental persister for run id. Nothing is written
// until the first commit, which stores a complete snapshot.
func (s *Store) Journal(id string) (*Journal, error) {
	if err := ValidateID(id); err != nil {
		return nil, err
	}
	return &Journal{store: s, id: id, minCompact: minCompactBytes}, nil
}

// Save stages r and waits until it is durable.
func (j *Journal) Save(r *Run) error { return j.Stage(r)() }

// Stage records the change from the last staged state to r and returns a
// function that blocks until the change is durable, returning any
// persistence error. The caller must hold the lock that guards r for the
// duration of Stage and must not hold it while waiting, or concurrent
// commits cannot be grouped. Like Store.Save, Stage stamps r.Version and
// r.UpdatedAt. A validation error is returned by the wait function and
// stages nothing.
func (j *Journal) Stage(r *Run) func() error {
	if r == nil {
		return failed(errors.New("state: cannot save a nil run"))
	}
	if r.ID != j.id {
		return failed(fmt.Errorf("state: journal of run %s cannot save run %s", j.id, r.ID))
	}
	r.Version = SchemaVersion
	r.UpdatedAt = time.Now().UTC()
	j.mu.Lock()
	defer j.mu.Unlock()
	p := &journalPending{done: make(chan error, 1)}
	if j.staged == nil || len(j.staged.Tasks) != len(r.Tasks) {
		if err := r.validate(); err != nil {
			return failed(err)
		}
		p.full = cloneRun(r)
		j.staged = cloneRun(r)
	} else {
		if err := r.validateHeader(); err != nil {
			return failed(err)
		}
		for i := range r.Tasks {
			if r.Tasks[i] == j.staged.Tasks[i] {
				continue
			}
			if err := r.Tasks[i].validate(); err != nil {
				return failed(fmt.Errorf("state: run %s: task %d (%s): %w", r.ID, i, r.Tasks[i].Path, err))
			}
			p.tasks = append(p.tasks, journalTask{Index: i, Task: r.Tasks[i]})
		}
		for _, jt := range p.tasks {
			j.staged.Tasks[jt.Index] = jt.Task
		}
		p.header = headerCopy(r)
		tasks := j.staged.Tasks
		*j.staged = *p.header
		j.staged.Tasks = tasks
	}
	j.queue = append(j.queue, p)
	return func() error { return j.wait(p) }
}

func failed(err error) func() error { return func() error { return err } }

// wait makes p durable: either an earlier leader already committed it, or
// this caller becomes the leader and commits everything queued.
func (j *Journal) wait(p *journalPending) error {
	j.commitMu.Lock()
	defer j.commitMu.Unlock()
	select {
	case err := <-p.done:
		return err
	default:
	}
	j.flushLocked()
	return <-p.done
}

// flushLocked commits every queued change; the caller holds commitMu.
func (j *Journal) flushLocked() {
	j.mu.Lock()
	batch := j.queue
	j.queue = nil
	j.mu.Unlock()
	if len(batch) == 0 {
		return
	}
	err := j.commit(batch)
	if err != nil {
		// Changes staged after this batch are diffs against state that is
		// not durable: fail them too, and make the next change a complete
		// snapshot under a new generation, which also supersedes anything
		// the failed write may have left in the journal.
		j.mu.Lock()
		for _, q := range j.queue {
			q.done <- err
		}
		j.queue = nil
		j.staged = nil
		j.mu.Unlock()
		if j.f != nil {
			j.f.Close()
			j.f = nil
		}
	}
	for _, q := range batch {
		q.done <- err
	}
}

// commit makes batch durable, by appending to the journal or, when the
// batch holds a complete run or no journal is open, by compacting.
func (j *Journal) commit(batch []*journalPending) error {
	start := 0
	var base *Run
	for i, q := range batch {
		if q.full != nil {
			base, start = q.full, i+1
		}
	}
	if base == nil && j.f != nil && !j.snapshotIntact() {
		// Another writer replaced the snapshot (for example a second
		// process's LoadAndRecover listing every run): records appended
		// now would extend a generation nobody reads. Rewrite the
		// durable state as a new generation instead.
		j.f.Close()
		j.f = nil
	}
	if base == nil && (j.f == nil || j.durable == nil) {
		if j.durable == nil {
			return errors.New("state: journal has no base snapshot")
		}
		base = cloneRun(j.durable)
	}
	if base != nil {
		for _, q := range batch[start:] {
			applyPending(base, q)
		}
		return j.compact(base)
	}

	var buf []byte
	seq := j.seq
	for _, q := range batch {
		seq++
		line, err := encodeLine(journalRecord{Seq: seq, Run: q.header, Tasks: q.tasks})
		if err != nil {
			return fmt.Errorf("state: encode journal record: %w", err)
		}
		buf = append(buf, line...)
	}
	if err := j.hooks.hit("append"); err != nil {
		return err
	}
	if _, err := j.f.Write(buf); err != nil {
		j.rollbackAppend()
		return fmt.Errorf("state: append journal of run %s: %w", j.id, err)
	}
	if err := j.hooks.hit("fsync"); err != nil {
		return err
	}
	if err := j.f.Sync(); err != nil {
		j.rollbackAppend()
		return fmt.Errorf("state: sync journal of run %s: %w", j.id, err)
	}
	j.seq = seq
	j.size += int64(len(buf))
	for _, q := range batch {
		applyPending(j.durable, q)
	}
	if j.size > j.minCompact && j.size > compactFactor*j.snapSize {
		// The batch is already durable; a failed compaction only leaves
		// the journal longer (or, after the snapshot moved on, makes the
		// next commit compact again).
		_ = j.compact(j.durable)
	}
	return nil
}

// snapshotIntact reports whether the snapshot on disk is still the one this
// journal's generation belongs to.
func (j *Journal) snapshotIntact() bool {
	fi, err := os.Stat(j.store.runPath(j.id))
	return err == nil && j.snapFile != nil && os.SameFile(fi, j.snapFile)
}

// rollbackAppend best-effort truncates a failed append so no part of it is
// replayed. The caller's failure handling also moves to a new generation.
func (j *Journal) rollbackAppend() {
	if j.f.Truncate(j.size) == nil {
		_ = j.f.Sync()
	}
}

func applyPending(r *Run, q *journalPending) {
	if q.full != nil {
		*r = *cloneRun(q.full)
		return
	}
	tasks := r.Tasks
	*r = *headerCopy(q.header)
	r.Tasks = tasks
	for _, jt := range q.tasks {
		r.Tasks[jt.Index] = jt.Task
	}
}

// compact writes base as a new snapshot generation and starts an empty
// journal for it. Crash ordering: the snapshot is renamed into place
// before the new journal exists, so a crash in between leaves a snapshot
// whose generation matches no journal (replay applies nothing) and every
// durable change is in the snapshot. The old journal is replaced only
// after that.
func (j *Journal) compact(base *Run) error {
	if j.f != nil {
		j.f.Close()
		j.f = nil
	}
	gen, err := newGeneration()
	if err != nil {
		return err
	}
	doc := snapshotDoc{Run: *base, Journal: &journalRef{Generation: gen}}
	doc.Version = JournalSchemaVersion
	data, err := json.MarshalIndent(&doc, "", "  ")
	if err != nil {
		return fmt.Errorf("state: encode run %s: %w", j.id, err)
	}
	data = append(data, '\n')
	if err := j.store.writeAtomic(j.store.runPath(j.id), data, j.hooks, "snapshot"); err != nil {
		return err
	}
	snapFile, err := os.Stat(j.store.runPath(j.id))
	if err != nil {
		return fmt.Errorf("state: stat run %s: %w", j.id, err)
	}
	if err := j.hooks.hit("journal-create"); err != nil {
		return err
	}
	header, err := encodeLine(journalHeader{Format: journalFormat, Run: j.id, Generation: gen})
	if err != nil {
		return err
	}
	if err := j.store.writeAtomic(j.store.journalPath(j.id), header, j.hooks, "journal"); err != nil {
		return err
	}
	f, err := os.OpenFile(j.store.journalPath(j.id), os.O_WRONLY|os.O_APPEND, fileMode)
	if err != nil {
		return fmt.Errorf("state: open journal of run %s: %w", j.id, err)
	}
	j.f = f
	j.gen = gen
	j.seq = 0
	j.size = int64(len(header))
	j.snapSize = int64(len(data))
	j.snapFile = snapFile
	j.durable = base
	return nil
}

// Close commits anything still queued, then folds the journal into a final
// version-SchemaVersion snapshot of the durable state and removes the
// journal. It never changes the logical durable state. If it fails, the
// snapshot and journal on disk remain a valid pair. After Close the next
// Stage starts over with a complete snapshot.
func (j *Journal) Close() error {
	j.commitMu.Lock()
	defer j.commitMu.Unlock()
	j.flushLocked()
	if j.f != nil {
		j.f.Close()
		j.f = nil
	}
	j.mu.Lock()
	j.staged = nil
	j.mu.Unlock()
	durable := j.durable
	j.durable = nil
	if durable == nil {
		return nil
	}
	doc := *durable
	doc.Version = SchemaVersion
	if err := doc.validate(); err != nil {
		return err
	}
	data, err := json.MarshalIndent(&doc, "", "  ")
	if err != nil {
		return fmt.Errorf("state: encode run %s: %w", j.id, err)
	}
	data = append(data, '\n')
	if err := j.store.writeAtomic(j.store.runPath(j.id), data, j.hooks, "final"); err != nil {
		return err
	}
	// The final snapshot no longer names a generation, so the journal is
	// already ignored; removing it is tidiness.
	if err := os.Remove(j.store.journalPath(j.id)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("state: remove journal of run %s: %w", j.id, err)
	}
	_ = syncDir(j.store.dir)
	return nil
}
