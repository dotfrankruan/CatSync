package executor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dotfrankruan/CatSync/internal/backend"
	"github.com/dotfrankruan/CatSync/internal/backend/rsync"
	"github.com/dotfrankruan/CatSync/internal/discovery"
	"github.com/dotfrankruan/CatSync/internal/partition"
	"github.com/dotfrankruan/CatSync/internal/process"
	"github.com/dotfrankruan/CatSync/internal/state"
	"github.com/dotfrankruan/CatSync/internal/target"
)

// destTarget converts the run's recorded destination for backend use.
func (e *Executor) destTarget() target.Destination {
	if e.run.Config.Direction.Effective() == state.DirectionRemoteToLocal {
		return target.Destination{User: e.run.Source.User, Host: e.run.Source.Host, Path: e.run.Source.Path}
	}
	return target.Destination{
		User: e.run.Destination.User,
		Host: e.run.Destination.Host,
		Path: e.run.Destination.Path,
	}
}

func (e *Executor) transferDirection() target.Direction {
	return target.Direction(e.run.Config.Direction.Effective())
}

func (e *Executor) localRoot() string {
	if e.run.Config.Direction.Effective() == state.DirectionRemoteToLocal {
		return e.run.Destination.Path
	}
	return e.run.Source.Path
}

// stageVerifyNone reports whether tasks complete immediately after their
// stage (verify mode none) or stay running until the batched size/content
// verification stage.
func (e *Executor) stageVerifyNone() bool {
	return e.run.Config.Verify == state.VerifyNone
}

// batchOutcome is one batch's result in the native small-file stage. The
// results slice is indexed by batch, so aggregation and logging follow
// batch order, never goroutine completion order.
type batchOutcome struct {
	started   bool
	cancelled bool
	stderr    string
	err       error
}

// captureWriter forwards writes to dst and keeps a bounded copy of the start,
// so a child's stderr can be classified (for example an authentication
// rejection) without hiding it from the operator.
type captureWriter struct {
	mu    sync.Mutex
	dst   io.Writer
	buf   bytes.Buffer
	limit int
}

func newCaptureWriter(dst io.Writer) *captureWriter {
	return &captureWriter{dst: dst, limit: 8 << 10}
}

func (w *captureWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	if w.buf.Len() < w.limit {
		room := w.limit - w.buf.Len()
		if room > len(p) {
			room = len(p)
		}
		w.buf.Write(p[:room])
	}
	w.mu.Unlock()
	if w.dst != nil {
		return w.dst.Write(p)
	}
	return len(p), nil
}

func (w *captureWriter) text() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

// authFailure wraps a failed ssh-driven invocation, marking authentication
// rejections so the interactive retry loop can offer re-authentication. ssh
// reports these only on stderr, so the caller passes its captured output.
func authFailure(cause error, stderr string) error {
	if backend.AuthFailure(stderr) {
		return fmt.Errorf("%w: %v (%s)", backend.ErrAuthentication, cause, firstLine(stderr))
	}
	return cause
}

// smallFileStage runs the native parallel-rsync small-file stage: the
// pending BackendFPSync tasks are packed into deterministic disjoint
// batches, and up to Config.Jobs rsync processes run concurrently, each
// transferring one batch via --files-from over NUL-delimited stdin. No
// no helper process is used; "fpsync" is kept only as the persisted backend
// name for compatibility with existing runs.
func (e *Executor) smallFileStage(ctx context.Context) error {
	idxs := e.pendingTasks(state.BackendFPSync)
	if len(idxs) == 0 {
		return nil
	}
	if err := e.remote.RequireStage(ctx); err != nil {
		if ferr := e.failBatch(e.tasksAt(idxs), fmt.Sprintf("remote transport is not available: %v", err)); ferr != nil {
			return ferr
		}
		return err
	}
	if !e.detectTools().Rsync {
		if ferr := e.failBatch(e.tasksAt(idxs), "rsync is not available"); ferr != nil {
			return ferr
		}
		return errors.New("rsync unavailable")
	}

	// Pack deterministically from the recorded plan order and sizes; the
	// same inputs always produce the same batches, so a resumed run
	// rebuilds equivalent batches from its pending tasks.
	byPath := make(map[string]*state.Task, len(idxs))
	var items []partition.Item
	for _, i := range idxs {
		t := &e.run.Tasks[i]
		byPath[t.Path] = t
		items = append(items, partition.Item{Path: t.Path, Size: t.Size})
	}
	batches, err := partition.Pack(items, partition.Config{
		MaxFiles: DefaultFilesPerPartition,
		MaxBytes: e.run.Config.LargeThreshold,
	})
	if err != nil {
		if ferr := e.failBatch(e.tasksAt(idxs), fmt.Sprintf("partition small files: %v", err)); ferr != nil {
			return ferr
		}
		return fmt.Errorf("executor: partition small files: %w", err)
	}

	// --no-implied-dirs requires explicit safe parents on the receiving
	// side. Uploads create them remotely in one batch; downloads create
	// local components without following symlinks.
	if e.run.Config.Direction.Effective() == state.DirectionRemoteToLocal {
		if err := ensureLocalParents(e.run.Destination.Path, e.tasksAt(idxs)); err != nil {
			if ferr := e.failBatch(e.tasksAt(idxs), fmt.Sprintf("prepare local destination parents: %v", err)); ferr != nil {
				return ferr
			}
			return err
		}
	} else {
		parents := map[string]struct{}{}
		for _, it := range items {
			if slash := strings.LastIndexByte(it.Path, '/'); slash >= 0 {
				parents[targetRemoteJoin(e.run.Destination.Path, it.Path[:slash])] = struct{}{}
			}
		}
		if len(parents) > 0 {
			dirs := make([]string, 0, len(parents))
			for d := range parents {
				dirs = append(dirs, d)
			}
			sort.Strings(dirs)
			if err := e.gateRemoteOp(ctx, func() error { return e.remote.MkdirParents(ctx, dirs) }); err != nil {
				if ferr := e.failBatch(e.tasksAt(idxs), fmt.Sprintf("create remote parent directories: %v", err)); ferr != nil {
					return ferr
				}
				return err
			}
		}
	}

	jobs := e.run.Config.Jobs
	if jobs > len(batches) {
		jobs = len(batches)
	}
	// While stages overlap, the batches run in slots of the shared
	// connection budget; slots this stage no longer needs (its last batches
	// are running) go back to the native pools at once.
	jobs, releaseSlots, err := e.smallFileSlots(ctx, jobs)
	if err != nil {
		// Only cancellation ends the wait; no task was marked running.
		return err
	}
	var slotMu sync.Mutex
	held := jobs
	releaseSlot := func(n int) {
		slotMu.Lock()
		n = min(n, held)
		held -= n
		slotMu.Unlock()
		releaseSlots(n)
	}
	defer releaseSlot(jobs)
	var launchedAll atomic.Bool
	e.logf("stage parallel-rsync: %d small file(s), %d batch(es), up to %d concurrent rsync process(es)",
		len(items), len(batches), jobs)

	// stageCtx lets the first unrecoverable batch failure cancel the
	// remaining in-flight batches and stop new launches.
	stageCtx, cancelStage := context.WithCancel(ctx)
	defer cancelStage()
	var cancelOnce sync.Once

	results := make([]batchOutcome, len(batches))

	sem := make(chan struct{}, jobs)
	var wg sync.WaitGroup
launch:
	for bi := range batches {
		// Never block waiting for a slot once the stage is done.
		if stageCtx.Err() != nil {
			break
		}
		select {
		case sem <- struct{}{}:
		case <-stageCtx.Done():
			break launch
		}
		// The select may acquire a slot at the same moment the stage is
		// cancelled; re-check before spawning so no new goroutine — and no
		// state transitions or subprocess — starts after cancellation.
		if stageCtx.Err() != nil {
			<-sem
			break
		}
		wg.Add(1)
		go func(bi int) {
			defer wg.Done()
			defer func() {
				<-sem
				if launchedAll.Load() {
					releaseSlot(1)
				}
			}()
			results[bi] = e.runSmallBatch(ctx, stageCtx, batches[bi], byPath)
			if results[bi].err != nil {
				// First failure wins: cancel the rest of the stage.
				cancelOnce.Do(cancelStage)
			}
		}(bi)
	}
	launchedAll.Store(true)
	wg.Wait()

	// Deterministic aggregation: report batch diagnostics in batch order,
	// never in goroutine completion order.
	var errs []string
	for bi, r := range results {
		if !r.started {
			continue
		}
		// A sibling cancelled because another batch failed is not another
		// root-cause error. Its rsync stderr is just the termination signal;
		// printing it for every in-flight batch buries the one real failure.
		if r.stderr != "" && !r.cancelled {
			e.warnf("parallel-rsync batch %d/%d stderr:\n%s", bi+1, len(results), r.stderr)
		}
		if r.err != nil {
			errs = append(errs, fmt.Sprintf("batch %d/%d: %v", bi+1, len(results), r.err))
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

// batchCancelMsg picks the task note for a cancelled batch: the
// interruption wording when the caller cancelled, the sibling wording when
// another batch's failure tore the stage down.
func batchCancelMsg(ctx context.Context) string {
	if ctx.Err() != nil {
		return "interrupted: catsync stopped before finishing; safe to resume"
	}
	return "cancelled: another small-file batch failed; safe to resume"
}

// runSmallBatch executes one batch of the native small-file stage: per-task
// source revalidation, durable running intent, one rsync invocation, then
// per-task post-checks. ctx is the caller's context; stageCtx is cancelled
// when the stage is torn down early.
//
// Cancellation is honored at every boundary: before any work, inside the
// revalidation loop, before persisting the batch's running intent, and after
// that save but before launching rsync (where the batch is reverted to
// pending in one save and rsync never starts).
func (e *Executor) runSmallBatch(ctx, stageCtx context.Context, batch partition.Batch, byPath map[string]*state.Task) (out batchOutcome) {
	// Never begin work on a batch when the stage is already cancelled.
	if stageCtx.Err() != nil {
		out.cancelled = true
		return out
	}
	out.started = true

	// 1. Revalidate each source file immediately before this batch starts,
	// catching changes that happened while the batch waited for a slot.
	requested := make([]*state.Task, 0, len(batch.Items))
	for _, it := range batch.Items {
		requested = append(requested, byPath[it.Path])
	}
	var active []*state.Task
	if e.run.Config.Direction.Effective() == state.DirectionRemoteToLocal {
		var err error
		active, err = e.recheckRemoteSource(stageCtx, requested, "before small-file batch")
		if err != nil {
			if stageCtx.Err() != nil {
				out.cancelled = true
				return out
			}
			out.err = err
			return out
		}
	} else {
		active = make([]*state.Task, 0, len(batch.Items))
		for _, t := range requested {
			if stageCtx.Err() != nil {
				// Stop mid-loop: remaining tasks are untouched and stay
				// pending.
				out.cancelled = true
				return out
			}
			ok, err := e.recheckBefore(t)
			if err != nil {
				out.err = err
				return out
			}
			if ok {
				active = append(active, t)
			}
		}
	}
	if len(active) == 0 {
		// Every task in this batch failed its pre-check (already recorded
		// as failed); no subprocess runs.
		return out
	}

	// 2. Persist the running intent of the whole batch in ONE atomic save
	// before the subprocess launches. A save failure aborts the batch
	// without leaving any task marked running.
	if stageCtx.Err() != nil {
		out.cancelled = true
		return out
	}
	if err := e.markBatchRunning(active); err != nil {
		out.err = err
		return out
	}

	// 3. The running intent is durable. If cancellation arrived before the
	// launch, revert the whole batch to pending in one save and never start
	// rsync.
	if stageCtx.Err() != nil {
		if rerr := e.revertToPending(active, batchCancelMsg(ctx)); rerr != nil {
			out.err = rerr
			return out
		}
		out.cancelled = true
		return out
	}

	// 4. One rsync invocation with the batch's NUL-delimited file list,
	// capturing output per batch (never into a shared buffer).
	paths := make([]string, 0, len(active))
	for _, t := range active {
		paths = append(paths, t.Path)
	}
	var stdout, stderr bytes.Buffer
	var reportedFiles atomic.Int64
	transferred := 0
	cfg := rsync.Config{
		Program:       e.progs.rsync(),
		Direction:     e.transferDirection(),
		SourceDir:     e.localRoot(),
		Dest:          e.destTarget(),
		SSH:           e.sshOpts(e.run.Config.IPv6),
		Rsh:           e.rsyncRsh(),
		Paths:         paths,
		NoImpliedDirs: true,
		Env:           e.rsyncEnv(),
		Stdout:        &stdout,
		Stderr:        &stderr,
		Progress:      e.addProgress,
		FileProgress: func(n int) {
			reportedFiles.Add(int64(n))
			e.progressCompletedFiles(n)
		},
	}
	// Overlapping stages: rsync's ssh must fail rather than prompt.
	cfg.SSH.BatchMode = e.overlapNoPrompt()
	// xfr# lines give live per-file progress while this long batch runs.
	// Reconcile against the authoritative post-check count on every exit,
	// including cancellation and failure (rsync may have sent some files).
	defer func() {
		if delta := transferred - int(reportedFiles.Load()); delta != 0 {
			e.progressAdjustCompletedFiles(delta)
		}
	}()
	if err := e.runRsyncBatch(stageCtx, &cfg, &stdout, &stderr); err != nil {
		out.stderr = stderr.String()
		if stageCtx.Err() != nil {
			// Cancelled by the caller or by a sibling batch failure: the
			// tasks were not transferred, so they return to pending.
			if rerr := e.revertToPending(active, batchCancelMsg(ctx)); rerr != nil {
				out.err = rerr
				return out
			}
			out.cancelled = true
			return out
		}
		rsErr := authFailure(err, stderr.String())
		if ferr := e.failBatch(active, fmt.Sprintf("rsync batch failed: %v", rsErr)); ferr != nil {
			out.err = ferr
			return out
		}
		out.err = fmt.Errorf("rsync batch failed: %w", rsErr)
		return out
	}
	out.stderr = stderr.String()

	// 4. Post-transfer source revalidation per task; verification=none
	// completes the task, otherwise it stays running for the batched
	// verification stage.
	if e.run.Config.Direction.Effective() == state.DirectionRemoteToLocal {
		var rerr error
		active, rerr = e.recheckRemoteSource(stageCtx, active, "after small-file batch")
		if rerr != nil {
			out.err = rerr
			return out
		}
	}
	// Files whose transfer finished count as done in the progress display,
	// as the native stages count theirs; verification is counted
	// separately ("checked"). The deferred reconciliation above adds only
	// the difference from optimistic xfr# counts.
	for _, t := range active {
		if e.run.Config.Direction.Effective() != state.DirectionRemoteToLocal {
			ok, rerr := e.recheckAfter(t)
			if rerr != nil {
				out.err = rerr
				return out
			}
			if !ok {
				continue
			}
		}
		if e.stageVerifyNone() {
			if cerr := e.completeTask(t); cerr != nil {
				out.err = cerr
				return out
			}
		}
		transferred++
	}
	return out
}

// rsyncLoginRetries is how many times a batch whose login was dropped is
// started again while stages overlap, and rsyncLoginBackoff the first wait
// (doubled for the next attempt).
const rsyncLoginRetries = 2

var rsyncLoginBackoff = 500 * time.Millisecond

// runRsyncBatch runs one rsync batch. It holds a slot of the run-wide login
// limit for the batch's login (see rsyncLogin), and a batch whose connection
// was dropped before the remote side sent anything (droppedLogin: for example
// sshd's MaxStartups refusing a connection) is started again up to
// rsyncLoginRetries times. That retry is a first attempt again: with 0 bytes
// received the remote rsync never ran, so nothing was written, and the
// batch's options are the same. This applies to a standalone parallel-rsync
// stage as well as to overlapping stages; a pure small-file run has only that
// stage, so it must not lose the protection.
func (e *Executor) runRsyncBatch(ctx context.Context, cfg *rsync.Config, stdout, stderr *bytes.Buffer) error {
	backoff := rsyncLoginBackoff
	for attempt := 0; ; attempt++ {
		stdout.Reset()
		stderr.Reset()
		err := e.runRsyncOnce(ctx, cfg, stdout)
		if err == nil || ctx.Err() != nil || attempt >= rsyncLoginRetries || !droppedLogin(err, stderr.String()) {
			return err
		}
		e.warnf("parallel-rsync: the connection was closed before rsync logged in (%s); starting the batch again in %v", firstLine(stderr.String()), backoff)
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return err
		}
		backoff *= 2
	}
}

// runRsyncOnce starts rsync once under the run-wide login limit.
func (e *Executor) runRsyncOnce(ctx context.Context, cfg *rsync.Config, stdout *bytes.Buffer) error {
	loggedIn, err := e.rsyncLogin(ctx)
	if err != nil {
		return err
	}
	defer loggedIn()
	run := *cfg
	run.Stdout = &firstWriteWriter{w: stdout, first: loggedIn}
	if cfg.Progress != nil {
		progress := cfg.Progress
		var once sync.Once
		run.Progress = func(n uint64) {
			once.Do(loggedIn)
			progress(n)
		}
	}
	return e.withConnection(func() error { return run.Run(ctx) })
}

// droppedLogin reports whether an rsync failure is a connection closed
// before the remote side sent a single byte, other than an authentication
// rejection: rsync exits 255 when its remote shell does (ssh's own failure
// status) and reports "connection unexpectedly closed (0 bytes received so
// far)".
func droppedLogin(err error, stderr string) bool {
	var exit *process.ExitError
	if !errors.As(err, &exit) || exit.Code != 255 {
		return false
	}
	return strings.Contains(stderr, "connection unexpectedly closed (0 bytes received so far)") &&
		!backend.AuthFailure(stderr)
}

// revertToPending returns running tasks to pending with a cancellation
// note, persisting the transition once for the whole batch. Like every
// batch transition it is atomic: runMu is held across the mutation and the
// single save, and a save failure restores every task's previous
// Status/Attempts/Error in memory — memory never claims pending while the
// durable record may still say running.
func (e *Executor) revertToPending(tasks []*state.Task, msg string) error {
	return e.transitionTasks(tasks, func(t *state.Task) {
		if t.Status == state.StatusRunning {
			t.Status = state.StatusPending
			t.Error = msg
		}
	})
}

func quoteAll(paths []string, max int) []string {
	shown := paths
	if len(shown) > max {
		shown = shown[:max]
	}
	out := make([]string, len(shown))
	for i, p := range shown {
		out[i] = fmt.Sprintf("%q", p)
	}
	if rest := len(paths) - len(shown); rest > 0 {
		out = append(out, fmt.Sprintf("and %d more", rest))
	}
	return out
}

// completeTask records a completed task after its post-checks passed, then
// retires any native checkpoint. Ordering is crash-safe:
//
//  1. The completed status is persisted while the checkpoint reference is
//     still present, so a crash cannot lose track of the checkpoint before
//     completion is durable. If this save fails, the in-memory transition is
//     rolled back and the error is returned; the checkpoint is untouched.
//  2. Only then is the checkpoint reference cleared (its own save) and the
//     file removed (best-effort, harmless if orphaned).
func (e *Executor) completeTask(t *state.Task) error {
	if err := e.markCompleted(t); err != nil {
		return err
	}
	return e.retireCheckpoint(t)
}

// checkpointDir returns the per-run checkpoint directory.
func (e *Executor) checkpointDir() (string, error) {
	abs, err := filepath.Abs(e.cfg.StateDir)
	if err != nil {
		return "", fmt.Errorf("executor: resolve state directory: %w", err)
	}
	return filepath.Join(abs, "checkpoints", e.run.ID), nil
}

func fileExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

// rsyncStage runs the conservative stage: one rsync invocation over the
// disjoint set of pending rsync-owned paths.
func (e *Executor) rsyncStage(ctx context.Context) error {
	idxs := e.pendingTasks(state.BackendRsync)
	if len(idxs) == 0 {
		return nil
	}
	if !e.detectTools().Rsync {
		for _, i := range idxs {
			if err := e.failTask(&e.run.Tasks[i], "rsync is no longer available"); err != nil {
				return err
			}
		}
		return errors.New("rsync unavailable")
	}

	requested := e.tasksAt(idxs)
	var active []*state.Task
	if e.run.Config.Direction.Effective() == state.DirectionRemoteToLocal {
		var err error
		active, err = e.recheckRemoteSource(ctx, requested, "before transfer")
		if err != nil {
			return err
		}
		if err := ensureLocalParents(e.run.Destination.Path, active); err != nil {
			if ferr := e.failBatch(active, fmt.Sprintf("prepare local destination parents: %v", err)); ferr != nil {
				return ferr
			}
			return err
		}
	} else {
		for _, t := range requested {
			ok, rerr := e.recheckBefore(t)
			if rerr != nil {
				return rerr
			}
			if ok {
				active = append(active, t)
			}
		}
	}
	if len(active) == 0 {
		return errors.New("all rsync tasks failed source revalidation")
	}
	paths := make([]string, 0, len(active))
	for _, t := range active {
		paths = append(paths, t.Path)
	}
	// One atomic running-intent save for the whole set; a failure means no
	// rsync launch and no partially-marked set.
	if err := e.markBatchRunning(active); err != nil {
		return err
	}
	e.logf("stage rsync: %d file(s)", len(active))
	var batchBytes uint64
	for _, t := range active {
		if t.Size > 0 {
			batchBytes += uint64(t.Size)
		}
	}
	label := fmt.Sprintf("rsync (%d files)", len(active))
	e.progressFileStart(label, batchBytes, 0)
	defer e.progressFileDone(label, 0)
	diag := newCaptureWriter(e.stderr)
	var reportedFiles atomic.Int64
	transferred := 0
	cfg := rsync.Config{
		Program:   e.progs.rsync(),
		Direction: e.transferDirection(),
		SourceDir: e.localRoot(),
		Dest:      e.destTarget(),
		SSH:       e.sshOpts(e.run.Config.IPv6),
		Rsh:       e.rsyncRsh(),
		Paths:     paths,
		Env:       e.rsyncEnv(),
		Stdout:    e.stdout,
		Stderr:    diag,
		Progress:  e.addFileProgress(label),
		FileProgress: func(n int) {
			reportedFiles.Add(int64(n))
			e.progressCompletedFiles(n)
		},
	}
	if e.run.Config.Direction.Effective() == state.DirectionRemoteToLocal {
		cfg.NoImpliedDirs = true
	}
	// Live xfr# progress is reconciled against final post-checks below.
	defer func() {
		if delta := transferred - int(reportedFiles.Load()); delta != 0 {
			e.progressAdjustCompletedFiles(delta)
		}
	}()
	if err := e.withConnection(func() error { return cfg.Run(ctx) }); err != nil {
		rsErr := authFailure(err, diag.text())
		if ctx.Err() == nil {
			for _, t := range active {
				if ferr := e.failTask(t, fmt.Sprintf("rsync failed: %v", rsErr)); ferr != nil {
					return ferr
				}
			}
		}
		return rsErr
	}
	if e.run.Config.Direction.Effective() == state.DirectionRemoteToLocal {
		var err error
		active, err = e.recheckRemoteSource(ctx, active, "after transfer")
		if err != nil {
			return err
		}
	}
	// Counted as done in the progress display like the other stages. The
	// deferred reconciliation above adds only the difference from xfr#.
	for _, t := range active {
		// One recheck and, without verification, one durable save per
		// file: stop at an interrupt. The files not reached stay running,
		// become pending with the interruption note, and the resume's
		// reconciliation claims them without a second transfer.
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("rsync stage interrupted: %w", err)
		}
		if e.run.Config.Direction.Effective() != state.DirectionRemoteToLocal {
			ok, rerr := e.recheckAfter(t)
			if rerr != nil {
				return rerr
			}
			if !ok {
				continue
			}
		}
		if e.stageVerifyNone() {
			if cerr := e.completeTask(t); cerr != nil {
				return cerr
			}
		}
		transferred++
	}
	return nil
}

// mirrorStage is the explicit destructive stage used only by `catsync sync`.
// It runs after every disjoint transfer stage has succeeded. A durable false
// intent is saved before launch so a crash or failure remains resumable; true
// is persisted only after rsync exits zero. --delete-delay ensures rsync does
// transfer work before removing destination-only entries.
func (e *Executor) mirrorStage(ctx context.Context) error {
	e.runMu.Lock()
	previous := e.run.MirrorReconciled
	e.run.MirrorReconciled = false
	e.runMu.Unlock()
	if err := e.saveRun(); err != nil {
		e.runMu.Lock()
		e.run.MirrorReconciled = previous
		e.runMu.Unlock()
		return err
	}
	e.logf("stage mirror-reconcile: exact archive mirror; destination-only entries will be deleted after transfer")
	cfg := rsync.MirrorConfig{
		Program: e.progs.rsync(), Direction: e.transferDirection(),
		SourceDir: e.localRoot(), Dest: e.destTarget(),
		SSH: e.sshOpts(e.run.Config.IPv6), Rsh: e.rsyncRsh(), Env: e.rsyncEnv(),
		Stdout: e.stdout, Stderr: e.stderr, Progress: e.addFileProgress("mirror reconcile"),
	}
	e.progressFileStart("mirror reconcile", 0, 0)
	defer e.progressFileDone("mirror reconcile", 0)
	if err := e.withConnection(func() error { return cfg.Run(ctx) }); err != nil {
		return err
	}
	// The full-tree archive pass also handles directories, symlinks, and
	// special entries that the optimized per-file planner does not own.
	type priorTask struct {
		index  int
		status state.Status
		err    string
	}
	var changed []priorTask
	e.runMu.Lock()
	for i := range e.run.Tasks {
		if e.run.Tasks[i].Status == state.StatusUnsupported || e.run.Tasks[i].Status == state.StatusSkipped {
			changed = append(changed, priorTask{i, e.run.Tasks[i].Status, e.run.Tasks[i].Error})
			e.run.Tasks[i].Status = state.StatusCompleted
			e.run.Tasks[i].Error = ""
		}
	}
	e.run.MirrorReconciled = true
	e.runMu.Unlock()
	if err := e.saveRun(); err != nil {
		e.runMu.Lock()
		e.run.MirrorReconciled = false
		for _, prior := range changed {
			e.run.Tasks[prior.index].Status = prior.status
			e.run.Tasks[prior.index].Error = prior.err
		}
		e.runMu.Unlock()
		return err
	}
	return nil
}

// mirrorPreview runs rsync's own itemized dry-run so `sync --dry-run` shows
// directory, symlink, metadata, content, and deletion changes that the
// regular-file planner alone cannot represent. It never mutates run state or
// either endpoint.
func (e *Executor) mirrorPreview(ctx context.Context) error {
	e.logf("mirror dry-run: itemizing exact archive changes and destination-only deletions")
	cfg := rsync.MirrorConfig{
		Program: e.progs.rsync(), Direction: e.transferDirection(),
		SourceDir: e.localRoot(), Dest: e.destTarget(),
		SSH: e.sshOpts(e.run.Config.IPv6), Rsh: e.rsyncRsh(), DryRun: true, Env: e.rsyncEnv(),
		Stdout: e.stdout, Stderr: e.stderr,
	}
	return cfg.Run(ctx)
}

// remoteSourceOperand is the remote path to probe for source revalidation:
// the tree root, or the single file of a point-to-point run, so a resume
// never rescans a large parent directory.
func (e *Executor) remoteSourceOperand() target.Destination {
	d := e.destTarget()
	if e.run.Source.File != "" {
		d.Path = path.Join(d.Path, e.run.Source.File)
	}
	return d
}

// recheckRemoteSource performs one batched remote source scan and retains
// only tasks whose regular-file size and nanosecond mtime still match the
// immutable plan.
func (e *Executor) recheckRemoteSource(ctx context.Context, tasks []*state.Task, phase string) ([]*state.Task, error) {
	var entries []discovery.Entry
	err := e.gateRemoteOp(ctx, func() error {
		var err error
		_, _, entries, err = e.remote.SourceManifest(ctx)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("remote source revalidation %s: %w", phase, err)
	}
	byPath := make(map[string]discovery.Entry, len(entries))
	for _, entry := range entries {
		byPath[entry.Path] = entry
	}
	active := make([]*state.Task, 0, len(tasks))
	for _, t := range tasks {
		entry, ok := byPath[t.Path]
		if !ok || entry.Kind != discovery.KindFile || entry.Size != t.Size || !entry.ModTime.Equal(t.ModTime) {
			if ferr := e.failTask(t, "remote source changed "+phase+"; start a new run"); ferr != nil {
				return nil, ferr
			}
			continue
		}
		active = append(active, t)
	}
	return active, nil
}

// ensureLocalParents creates download parent directories one component at a
// time and refuses an existing symlink or non-directory component. Combined
// with rsync --no-implied-dirs this prevents a remote relative path from
// escaping through an implied local parent symlink.
func ensureLocalParents(root string, tasks []*state.Task) error {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return err
	}
	seen := map[string]struct{}{}
	for _, t := range tasks {
		parent := filepath.Dir(filepath.FromSlash(t.Path))
		if parent == "." {
			continue
		}
		cur := root
		for _, elem := range strings.Split(filepath.ToSlash(parent), "/") {
			cur = filepath.Join(cur, elem)
			if _, done := seen[cur]; done {
				continue
			}
			seen[cur] = struct{}{}
			fi, err := os.Lstat(cur)
			switch {
			case err == nil && fi.IsDir():
				continue
			case err == nil:
				return fmt.Errorf("%s is not a directory", cur)
			case errors.Is(err, os.ErrNotExist):
				if err := os.Mkdir(cur, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
					return err
				}
			case err != nil:
				return err
			}
		}
	}
	return nil
}

// verifyStage performs the requested completion verification for every task
// that finished its stage. Verification is batched: one remote manifest
// collection covers all tasks, never one SSH connection per file.
//
// Interruption: the stage checks the context before every per-file step
// (each one is a durable state save and, for a native task, a temp
// removal, so a large tree spends most of the stage there) and returns an
// error wrapping ctx.Err() as soon as it ends. A remote command (manifest,
// hash-tool probe, hash batch) cut short by the cancellation fails no
// task: the unverified tasks stay running, execute converts them to
// pending with the interruption note, and the resume verifies them again.
// The one task whose completion was being recorded when the cancellation
// arrived still gets its bounded post-publish temp removal
// (completeNativeTask, tempCleanupTimeout).
func (e *Executor) verifyStage(ctx context.Context) error {
	if e.run.Config.Verify == state.VerifyNone {
		return nil
	}
	e.runMu.Lock()
	var candidates []*state.Task
	for i := range e.run.Tasks {
		if e.run.Tasks[i].Status == state.StatusRunning {
			candidates = append(candidates, &e.run.Tasks[i])
		}
	}
	e.runMu.Unlock()
	if len(candidates) == 0 {
		return nil
	}
	interrupted := func() error {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("verification interrupted: %w", err)
		}
		return nil
	}
	if err := interrupted(); err != nil {
		return err
	}
	e.logf("verify: size check of %d file(s) (size equality is not content proof)", len(candidates))
	var manifest map[string]discovery.RemoteEntry
	known := true
	var err error
	if e.run.Config.Direction.Effective() == state.DirectionRemoteToLocal {
		manifest, err = collectLocalManifest(e.run.Destination.Path)
	} else {
		manifest, known, err = e.remote.DestManifest(ctx)
	}
	if ierr := interrupted(); ierr != nil {
		return ierr
	}
	if err != nil || !known {
		if err == nil {
			err = errors.New("destination state unavailable")
		}
		for _, t := range candidates {
			if ferr := e.failTask(t, fmt.Sprintf("size verification failed: %v", err)); ferr != nil {
				return ferr
			}
		}
		return err
	}
	var failures []string
	var sizeOK []*state.Task
	for _, t := range candidates {
		entry, ok := manifest[t.Path]
		switch {
		case !ok:
			if ferr := e.failTask(t, "size verification failed: file missing at the destination after transfer"); ferr != nil {
				return ferr
			}
			failures = append(failures, t.Path)
		case entry.Size != t.Size:
			if ferr := e.failTask(t, fmt.Sprintf("size verification failed: source %d bytes, destination %d bytes", t.Size, entry.Size)); ferr != nil {
				return ferr
			}
			failures = append(failures, t.Path)
		default:
			sizeOK = append(sizeOK, t)
		}
	}
	if len(sizeOK) == 0 {
		return fmt.Errorf("size verification failed for %d file(s): %s", len(failures), strings.Join(quoteAll(failures, 5), ", "))
	}
	// completeAll records the verified tasks completed one by one and
	// stops at the first sign of the interruption.
	completeAll := func(tasks []*state.Task) error {
		for _, t := range tasks {
			if err := interrupted(); err != nil {
				return err
			}
			e.progressChecked(1)
			if err := e.completeVerifiedTask(ctx, t); err != nil {
				return err
			}
		}
		return nil
	}

	if e.run.Config.Verify == state.VerifySize {
		if err := completeAll(sizeOK); err != nil {
			return err
		}
		if len(failures) > 0 {
			return fmt.Errorf("size verification failed for %d file(s): %s", len(failures), strings.Join(quoteAll(failures, 5), ", "))
		}
		return nil
	}

	capability, toolErr := e.remote.HashCapability(ctx)
	if err := interrupted(); err != nil {
		return err
	}
	tool := capability.Tool
	if toolErr != nil {
		for _, t := range sizeOK {
			if ferr := e.failTask(t, fmt.Sprintf("SHA-256 capability detection failed: %v", toolErr)); ferr != nil {
				return ferr
			}
		}
		return toolErr
	}
	if tool == "" {
		if e.run.Config.Verify == state.VerifySHA256 {
			err := errors.New("remote endpoint has no supported SHA-256 utility; install sha256sum, shasum, openssl, or busybox sha256sum")
			for _, t := range sizeOK {
				if ferr := e.failTask(t, err.Error()); ferr != nil {
					return ferr
				}
			}
			return err
		}
		// Default auto mode deliberately degrades to size only. It never
		// reads remote file contents back through SFTP as a fallback.
		e.finalWarnings = append(e.finalWarnings, noRemoteHashToolWarning)
		if err := completeAll(sizeOK); err != nil {
			return err
		}
		if len(failures) > 0 {
			return fmt.Errorf("size verification failed for %d file(s): %s", len(failures), strings.Join(quoteAll(failures, 5), ", "))
		}
		return nil
	}

	e.logf("verify: SHA-256 content check of %d file(s) using remote %s", len(sizeOK), tool)
	remote, err := e.remote.Hashes(ctx, tool, sizeOK)
	if ierr := interrupted(); ierr != nil {
		return ierr
	}
	if err != nil {
		for _, t := range sizeOK {
			if ferr := e.failTask(t, fmt.Sprintf("SHA-256 verification failed: %v", err)); ferr != nil {
				return ferr
			}
		}
		return err
	}
	for _, t := range sizeOK {
		if err := interrupted(); err != nil {
			return err
		}
		local, lerr := e.localHash(ctx, t)
		if ierr := interrupted(); ierr != nil {
			return ierr
		}
		if lerr != nil {
			if ferr := e.failTask(t, fmt.Sprintf("SHA-256 verification failed: hash local endpoint: %v", lerr)); ferr != nil {
				return ferr
			}
			failures = append(failures, t.Path)
			continue
		}
		if local != remote[t.Path] {
			if ferr := e.failTask(t, fmt.Sprintf("SHA-256 verification failed: local %s, remote %s", local, remote[t.Path])); ferr != nil {
				return ferr
			}
			failures = append(failures, t.Path)
			continue
		}
		e.progressChecked(1)
		if err := e.completeVerifiedTask(ctx, t); err != nil {
			return err
		}
	}
	if len(failures) > 0 {
		return fmt.Errorf("verification failed for %d file(s): %s", len(failures), strings.Join(quoteAll(failures, 5), ", "))
	}
	return nil
}

func (e *Executor) completeVerifiedTask(ctx context.Context, t *state.Task) error {
	// Native tasks: the temp path comes from the checkpoint, which stays
	// referenced until the temp is gone (see completeNativeTask).
	if t.Backend == state.BackendMSCP || t.Backend == state.BackendSFTP {
		return e.completeNativeTask(ctx, nil, t, e.nativeTempPath(t))
	}
	return e.completeTask(t)
}

// targetRemoteJoin joins the remote destination root with a slash-separated
// relative directory.
func targetRemoteJoin(base, rel string) string {
	return strings.TrimSuffix(base, "/") + "/" + rel
}

// sshOpts renders the backend SSH options for a run. The configured ssh
// program override (CATSYNC_SSH) reaches rsync's -e transport as well as
// the manifest/mkdir invocations, so diagnostics and tests control the
// whole ssh path CatSync itself starts
// resolution and is not affected.
func (e *Executor) sshOpts(ipv6 bool) backend.SSH {
	return backend.SSH{IPv6: ipv6, Port: e.run.Config.Port, Program: e.progs.sshProgram(), Options: e.streamSSHOptions()}
}
