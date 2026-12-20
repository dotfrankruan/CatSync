// Package executor drives the durable CatSync run lifecycle: it validates
// the configuration, locks the destination, discovers the source, collects
// the remote manifest in one batched SSH call, plans disjoint backend sets,
// persists the run before any transfer, executes the new-file stages (native
// SFTP small files, native parallel-rsync small-file batches, and the native
// multistream large-file stage, persisted compatibility backend name
// "mscp") — at the same time when no connection can prompt, within one
// connection budget — then the conservative rsync stage, verifies, and only
// then marks tasks completed. Every path has exactly one owning stage, so no
// destination path ever has concurrent writers.
//
// Resume loads a persisted run, recovers interrupted state, reacquires the
// destination lock, revalidates source metadata, and continues pending and
// failed tasks with the run's recorded immutable configuration: small-file
// batches are rebuilt deterministically from pending tasks (legacy
// legacy helper fields are ignored and retired on completion), large files
// resume from their native multistream checkpoints, and rsync resumes
// through its partial directory.
//
// State transitions are persisted atomically before and after every
// meaningful operation: a task is marked running before its subprocess
// launches, a subprocess failure marks it failed (never completed),
// cancellation returns running tasks to pending with an interruption note,
// and native checkpoints are removed only after completion is durable.
package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/dotfrankruan/CatSync/internal/backend"
	"github.com/dotfrankruan/CatSync/internal/backend/multistream"
	"github.com/dotfrankruan/CatSync/internal/bytesize"
	"github.com/dotfrankruan/CatSync/internal/daemon"
	"github.com/dotfrankruan/CatSync/internal/discovery"
	"github.com/dotfrankruan/CatSync/internal/planner"
	"github.com/dotfrankruan/CatSync/internal/process"
	progressui "github.com/dotfrankruan/CatSync/internal/progress"
	"github.com/dotfrankruan/CatSync/internal/rsh"
	"github.com/dotfrankruan/CatSync/internal/sshmux"
	"github.com/dotfrankruan/CatSync/internal/state"
	"github.com/dotfrankruan/CatSync/internal/target"
)

// Tuning constants of the MVP orchestration.
const (
	// DefaultFilesPerPartition is the maximum number of files in one
	// native small-file batch.
	DefaultFilesPerPartition = 2000

	// MaxSSHConnections bounds the estimated global SSH connection count,
	// computed as Jobs × Streams (each transfer job may hold Streams
	// connections, and auxiliary phases use at most one). Configurations
	// exceeding the cap are rejected so a typo cannot open hundreds of
	// connections to a host.
	MaxSSHConnections = 64
)

// Sentinel errors; test them with errors.Is.
var (
	// ErrInvalidConfig rejects an inconsistent executor configuration;
	// the CLI maps it to the usage exit status.
	ErrInvalidConfig = errors.New("executor: invalid configuration")
	// ErrNotResumable reports a run with no work left to resume.
	ErrNotResumable = errors.New("executor: run is not resumable")
	// ErrPlanningInterrupted reports a cancellation (signal, cancel, or
	// caller deadline) that arrived before a plan existed. No run is
	// recorded, so the next invocation plans afresh. The error also wraps
	// the context error, so errors.Is(err, context.Canceled) holds.
	ErrPlanningInterrupted = errors.New("executor: planning interrupted; no run was recorded")
)

// planningInterrupted classifies a planning-step error. It returns nil when
// err is a genuine failure of the step, and an ErrPlanningInterrupted error
// when the step failed because planning was cancelled: the caller's context
// is done, or err itself carries context.Canceled. A cancelled step says
// nothing about what the remote end supports, so it must never select a
// fallback such as the conservative all-rsync plan.
//
// A context.DeadlineExceeded inside err while ctx is still live is an
// internal timeout of the step (the remote end did not answer in time) and
// stays a genuine failure.
func planningInterrupted(ctx context.Context, step string, err error) error {
	if err == nil {
		return nil
	}
	cause := ctx.Err()
	if cause == nil {
		if !errors.Is(err, context.Canceled) {
			return nil
		}
		cause = context.Canceled
	}
	if errors.Is(err, cause) {
		return fmt.Errorf("%w (during %s): %w", ErrPlanningInterrupted, step, err)
	}
	return fmt.Errorf("%w (during %s): %w (%v)", ErrPlanningInterrupted, step, cause, err)
}

// Programs names the external executables. An empty field uses the default
// program name resolved through PATH.
type Programs struct {
	SSH   string
	Rsync string
}

func (p Programs) ssh() string { return orDefault(p.SSH, "ssh") }

// sshProgram returns the ssh override exactly as configured: empty means
// the transport and probe default to "ssh".
func (p Programs) sshProgram() string { return p.SSH }

func (p Programs) rsync() string { return orDefault(p.Rsync, "rsync") }

func orDefault(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

// Config describes one executor invocation. Sync uses every field; Resume
// uses only StateDir, Programs, Env, Stdout, and Stderr — the run's
// recorded configuration is authoritative for everything else.
type Config struct {
	// Direction selects upload or download. Empty preserves the historical
	// local-to-remote behavior.
	Direction target.Direction
	// SourceDir is the absolute local endpoint: source directory for uploads
	// and destination directory for downloads. For a single-file upload it
	// is the file's parent directory and SourceFile names the file.
	SourceDir string
	// SourceFile is the base name of the single source file when the upload
	// source operand names a regular file; the plan contains exactly that
	// one file. Empty means a directory-tree transfer.
	SourceFile string
	// Dest is the remote endpoint: destination for uploads, source for downloads.
	Dest target.Destination
	// Backend is the requested backend selection (auto or concrete).
	Backend state.Backend
	// DryRun plans and persists the run without transferring data.
	DryRun bool
	// Fresh forces a brand-new run even when an interrupted run for the same
	// source, destination, direction, and command exists. By default such a
	// run is resumed, because re-planning would redo work it already did.
	Fresh bool
	// Mirror performs a final whole-tree archive reconciliation with delayed
	// deletion. False is copy-only and never deletes destination entries.
	Mirror bool
	// IPv6 restricts backend tools and auxiliary SSH calls to IPv6.
	IPv6 bool
	// Port selects an explicit SSH server port. Zero uses ssh_config.
	Port int
	// Verify is the completion verification mode: none or size.
	Verify string
	// Jobs caps concurrent transfer processes.
	Jobs int
	// Streams caps SSH sessions per large-file transfer.
	Streams int
	// LargeThreshold is the size in bytes at which a file counts as large.
	LargeThreshold uint64
	// Transport selects the remote transport: "" or "ssh" keeps the
	// historical SSH data path; "daemon" uses one bootstrap session plus the
	// catsyncd mTLS data path.
	Transport string
	// DaemonPort is the daemon TCP port; 0 asks the server for an ephemeral
	// port (the actual port comes from ready).
	DaemonPort int
	// DaemonTransport is "tcp" (default) or the experimental "quic".
	DaemonTransport string
	// DaemonBootstrap is "direct" (default) or "ssh-forward".
	DaemonBootstrap string
	// RemoteCatsyncd is the remote executable name or path.
	RemoteCatsyncd string
	// QUICQLogPath writes a local qlog trace for daemon QUIC diagnostics.
	QUICQLogPath string
	// RemoteQUICQLogPath asks the remote catsyncd to write its qlog there.
	RemoteQUICQLogPath string
	// DaemonListen is the remote --listen value; empty derives from the
	// transport mode and port.
	DaemonListen string
	// DaemonAddr overrides the data connection address as host:port.
	DaemonAddr string
	// DaemonExplicit records which daemon flags the user set on a resume, so
	// only those dimensions override the recorded run configuration.
	DaemonExplicit map[string]bool
	// SSHMux selects OpenSSH connection multiplexing for the SSH transport:
	// "auto" starts one private master per run that the short auxiliary
	// ssh commands share, and opts every data stream out of multiplexing;
	// "off" or empty adds no multiplexing options anywhere, leaving
	// ssh_config in charge. The CLI default is auto. It is a per-invocation
	// connection setting, so it is never recorded in run state: a resume
	// uses the value of the resuming invocation.
	SSHMux string
	// AuthRetry enables the interactive re-authentication loop: a stage that
	// fails because ssh authentication was rejected (for example an expired
	// certificate) asks the operator to renew the credentials and then retries
	// the stage. Zero keeps the fail-fast behavior.
	AuthRetry int
	// Prompt asks the operator a yes/no question and reports the answer. It is
	// only consulted when AuthRetry is positive and nil disables the loop.
	Prompt func(question string) (bool, error)
	// StateDir holds the durable run state.
	StateDir string
	// Programs overrides the external executables (tests, diagnostics).
	Programs Programs
	// Env lists environment additions for every child process (see
	// process.Spec.Env); nil inherits the environment unchanged.
	Env []string
	// Stdout and Stderr receive progress and diagnostics; nil discards.
	Stdout io.Writer
	Stderr io.Writer
	// Progress enables aggregate transfer progress on Stderr.
	Progress bool
	// ProgressTerminal selects a single-line terminal redraw; false emits
	// periodic newline snapshots suitable for redirected logs.
	ProgressTerminal bool
}

// validateFull checks a Sync configuration.
func (c *Config) validateFull() error {
	direction := c.direction()
	if direction != target.LocalToRemote && direction != target.RemoteToLocal {
		return fmt.Errorf("%w: invalid direction %q", ErrInvalidConfig, c.Direction)
	}
	if !c.Backend.Valid() {
		return fmt.Errorf("%w: backend %q", ErrInvalidConfig, c.Backend)
	}
	switch c.Verify {
	case state.VerifyAuto, state.VerifyNone, state.VerifySize, state.VerifySHA256:
	default:
		return fmt.Errorf("%w: verify mode %q", ErrInvalidConfig, c.Verify)
	}
	if c.Jobs < 1 {
		return fmt.Errorf("%w: jobs must be at least 1, got %d", ErrInvalidConfig, c.Jobs)
	}
	if c.Streams < 1 {
		return fmt.Errorf("%w: streams must be at least 1, got %d", ErrInvalidConfig, c.Streams)
	}
	if c.Jobs > MaxSSHConnections {
		return fmt.Errorf("%w: jobs = %d exceeds the SSH connection budget %d", ErrInvalidConfig, c.Jobs, MaxSSHConnections)
	}
	if c.Streams > MaxSSHConnections {
		return fmt.Errorf("%w: streams = %d exceeds the SSH connection budget %d", ErrInvalidConfig, c.Streams, MaxSSHConnections)
	}
	if c.Port < 0 || c.Port > 65535 {
		return fmt.Errorf("%w: SSH port %d is outside 1..65535", ErrInvalidConfig, c.Port)
	}
	if err := c.validateTransportConfig(); err != nil {
		return err
	}
	if strings.TrimSpace(c.StateDir) == "" {
		return fmt.Errorf("%w: state directory is empty", ErrInvalidConfig)
	}
	if c.SourceDir == "" || !filepath.IsAbs(c.SourceDir) {
		return fmt.Errorf("%w: local endpoint %q is not absolute", ErrInvalidConfig, c.SourceDir)
	}
	if c.Mirror && c.SourceFile != "" {
		return fmt.Errorf("%w: mirror sync needs a directory source; a single file is copied point-to-point (use copy)", ErrInvalidConfig)
	}
	if err := backend.ValidateDestination(c.Dest); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	// The ssh override reaches rsync's -e transport, which rsync splits on
	// whitespace; refuse overrides it cannot represent instead of silently
	// running a different command.
	if err := (backend.SSH{Program: c.Programs.SSH, Port: c.Port}).ValidateTransport(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	for _, p := range []struct{ name, value string }{
		{"CATSYNC_SSH", c.Programs.SSH},
		{"CATSYNC_RSYNC", c.Programs.Rsync},
	} {
		if strings.ContainsRune(p.value, 0) {
			return fmt.Errorf("%w: %s contains a NUL byte", ErrInvalidConfig, p.name)
		}
	}
	return nil
}

func (c *Config) direction() target.Direction {
	if c.Direction == "" {
		return target.LocalToRemote
	}
	return c.Direction
}

// validateResume checks the fields Resume consumes.
func (c *Config) validateResume() error {
	if strings.TrimSpace(c.StateDir) == "" {
		return fmt.Errorf("%w: state directory is empty", ErrInvalidConfig)
	}
	if c.SSHMux != "" && !sshmux.ValidMode(c.SSHMux) {
		return fmt.Errorf("%w: unknown ssh multiplexing mode %q", ErrInvalidConfig, c.SSHMux)
	}
	return nil
}

// lockedWriter serializes concurrent writes to one underlying writer. The
// native large-file stage runs several ssh/SFTP sessions concurrently and
// they all share the run's stderr.
type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (w *lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.w.Write(p)
}

// Executor carries one run's shared machinery.
type Executor struct {
	cfg      Config
	progs    Programs
	store    *state.Store
	stdout   io.Writer
	stderr   io.Writer
	progress *progressui.Reporter

	// run is the active run document. runMu serializes task transitions
	// and the staging of saves so concurrent native workers never corrupt
	// the document.
	run   *state.Run
	runMu sync.Mutex

	// saveFn stages the run for persistence. It is called with runMu held
	// and returns a function that blocks until the staged state is durable;
	// callers run that wait with runMu released, so saves arriving together
	// from concurrent workers and stages share one journal write and fsync
	// (group commit). It defaults to the run's journal and is replaced in
	// tests to inject persistence failures. A failed save is always
	// propagated to the caller and never silently swallowed when it could
	// affect correctness or resumability.
	saveFn func(*state.Run) func() error
	// journal is the run's incremental persister, opened by the first save
	// and closed (compacted to a single snapshot) before the destination
	// lock is released. Guarded by runMu.
	journal *state.Journal
	// skipJournalClose, set by tests, leaves the journal as a crash would.
	skipJournalClose bool

	// finalWarnings are emitted only after a successful run is durably
	// completed, so a verification downgrade cannot be lost among transfer
	// progress lines.
	finalWarnings []string

	// remote is the transport implementation (SSH or daemon) for this
	// executor; daemonClient owns the one-shot bootstrap session.
	remote       remoteOps
	daemonClient *daemon.Client

	// Daemon mode starts one local rsh agent so rsync's -e transport never
	// opens a second ssh session; these fields hold its environment.
	rshAgent   *rsh.Agent
	rshEnv     []string
	rshCommand string

	// mux is the run's private ssh multiplexing master (nil when off,
	// unsupported, or it could not start); muxTried prevents a second
	// start attempt, and muxMode is the mode it settled on. See sshmux.go.
	mux      *sshmux.Master
	muxTried bool
	muxMode  string

	// overlap is the shared state of the new-file stages while they run at
	// the same time (see overlap.go); nil whenever stages run one by one.
	// It is set before the stage goroutines start and cleared after they
	// all returned.
	overlap *overlapRun
	// standaloneLoginMu guards standaloneLoginGate. A pure small-file run
	// has no overlapRun, but its parallel rsync batches still share one ssh
	// login limit so they cannot trip the server's MaxStartups.
	standaloneLoginMu   sync.Mutex
	standaloneLoginGate *loginGate
	// forceSequential disables stage overlap (tests compare both orders).
	forceSequential bool
	// stageHook, when set by tests, observes stage boundaries.
	stageHook func(stage, event string)
	// sessionEventHook, when set by tests, observes every SFTP pool event
	// of the native stages.
	sessionEventHook func(stage string, ev multistream.SessionEvent)
	// overlapDoneHook, when set by tests, receives the connection budget's
	// slots still in use and its peak once every overlapping stage
	// returned.
	overlapDoneHook func(used, peak int)
	// overlapLoginsHook, when set by tests, receives the run-wide login
	// limit and the largest number of logins in progress at once when the
	// overlapping stages have returned.
	overlapLoginsHook func(limit, peak int)
	// stagesHook, when set by tests, may wrap the overlap group's stages.
	stagesHook func([]transferStage) []transferStage
}

func newExecutor(cfg Config) (*Executor, error) {
	store, err := state.NewStore(cfg.StateDir)
	if err != nil {
		return nil, err
	}
	e := &Executor{
		cfg:    cfg,
		progs:  cfg.Programs,
		store:  store,
		stdout: cfg.Stdout,
		stderr: cfg.Stderr,
	}
	e.saveFn = e.journalStage
	if e.stdout == nil {
		e.stdout = io.Discard
	}
	if e.stderr == nil {
		e.stderr = io.Discard
	}
	// Child stderr can arrive concurrently from several ssh sessions, and
	// overlapping stages log and run rsync concurrently.
	e.stderr = &lockedWriter{w: e.stderr}
	if e.stdout != io.Discard {
		e.stdout = &lockedWriter{w: e.stdout}
	}
	return e, nil
}

func (e *Executor) logf(format string, args ...any) {
	if e.progress != nil {
		e.progress.Clear()
		defer e.progress.Redraw()
	}
	fmt.Fprintf(e.stdout, format+"\n", args...)
}

func (e *Executor) warnf(format string, args ...any) {
	if e.progress != nil {
		e.progress.Clear()
		defer e.progress.Redraw()
	}
	fmt.Fprintf(e.stderr, "catsync: "+format+"\n", args...)
}

func (e *Executor) startProgress() {
	if !e.cfg.Progress || e.run == nil || e.progress != nil {
		return
	}
	var total, baseline uint64
	for _, task := range e.run.Tasks {
		if task.Size <= 0 {
			continue
		}
		size := uint64(task.Size)
		if e.run.Config.Mirror {
			// The mirror reconciliation re-examines the whole tree.
			total += size
			continue
		}
		switch task.Status {
		case state.StatusPending, state.StatusFailed, state.StatusRunning, state.StatusCompleted:
			// The planned transfer set: completed files still count so a
			// resumed run's bar describes the whole transfer.
			total += size
		}
		if task.Status == state.StatusCompleted {
			baseline += size
			continue
		}
		if task.Status == state.StatusPending || task.Status == state.StatusFailed || task.Status == state.StatusRunning {
			baseline += e.nativeCompletedBytes(&task)
		}
	}
	var width func() int
	if e.cfg.ProgressTerminal {
		// The raw stream, not the locked wrapper, so the terminal's size
		// can be read.
		width = progressui.TerminalWidth(e.cfg.Stderr)
	}
	e.progress = progressui.NewWithWidth(e.stderr, total, baseline, e.cfg.ProgressTerminal, width)
	if e.effectiveTransport() == "daemon" {
		e.progress.SetConnLabel("conns")
	}
	// Seed the file counters from the run's recorded state so a resume shows
	// the whole job, not just this process's work.
	var completed, skipped int
	for _, task := range e.run.Tasks {
		switch task.Status {
		case state.StatusCompleted:
			completed++
		case state.StatusSkipped:
			skipped++
		}
	}
	e.progress.FilesTotal(len(e.run.Tasks))
	e.progress.CompletedFiles(completed)
	e.progress.SkippedFiles(skipped)
	// Redraw now that the counters reflect the run's recorded state.
	e.progress.Phase("starting")
	if baseline > 0 {
		// Say what the fast-forward means, and why it can be slightly below
		// the interrupted figure: bytes written but not fsynced before the
		// interruption are not durable and get transferred again.
		e.logf("resume: continuing from %s of %s already durable (chunks confirmed by checkpoints)",
			bytesize.Human(baseline), bytesize.Human(total))
	}
}

// nativeCompletedBytes reports how many bytes of a native large-file task are
// already durably transferred according to its checkpoint, so a resumed run's
// progress starts where the interrupted one stopped. Unknown or unreadable
// state contributes nothing.
func (e *Executor) nativeCompletedBytes(t *state.Task) uint64 {
	if t.Backend != state.BackendMSCP || t.Checkpoint == "" {
		return 0
	}
	ck, err := multistream.LoadCheckpoint(t.Checkpoint)
	if err != nil {
		return 0
	}
	chunks, err := multistream.Plan(ck.Size, ck.ChunkSize)
	if err != nil {
		return 0
	}
	completed := ck.CompletedSet()
	var done uint64
	for _, chunk := range chunks {
		if _, ok := completed[chunk.Index]; ok {
			done += uint64(chunk.Length)
		}
	}
	if done > ck.Size {
		done = ck.Size
	}
	return done
}

func (e *Executor) addProgress(n uint64) {
	if e.progress != nil {
		e.progress.Add(n)
	}
}

// addFileProgress returns a callback that credits bytes to one active file in
// the progress display.
func (e *Executor) addFileProgress(label string) func(uint64) {
	if e.progress == nil {
		return nil
	}
	return func(n uint64) { e.progress.FileAdd(label, n) }
}

// progressFileStart begins a per-file progress entry at the bytes already
// durable (a resumed transfer).
func (e *Executor) progressFileStart(label string, size, done uint64) {
	if e.progress != nil {
		e.progress.FileStart(label, size, done)
	}
}

// progressFileDone removes a per-file entry and counts the finished files.
func (e *Executor) progressFileDone(label string, countFiles int) {
	if e.progress == nil {
		return
	}
	e.progress.FileEnd(label)
	e.progress.CompletedFiles(countFiles)
}

// progressCompletedFiles counts n finished file transfers in the display,
// for stages without a per-file entry (rsync batches).
func (e *Executor) progressCompletedFiles(n int) {
	if e.progress != nil {
		e.progress.CompletedFiles(n)
	}
}

// progressAdjustCompletedFiles reconciles files reported optimistically by
// rsync's xfr# lines with the batch's final post-check count.
func (e *Executor) progressAdjustCompletedFiles(n int) {
	if e.progress != nil {
		e.progress.AdjustCompletedFiles(n)
	}
}

// progressChecked counts verified files in the display.
func (e *Executor) progressChecked(n int) {
	if e.progress != nil {
		e.progress.CheckedFiles(n)
	}
}

// progressConnDelta reports an SSH connection opening (+1) or closing (-1).
func (e *Executor) progressConnDelta(delta int) {
	if e.progress != nil {
		e.progress.ConnDelta(delta)
	}
}

// withConnection wraps one ssh-driving operation so the display's connection
// counter covers it.
func (e *Executor) withConnection(fn func() error) error {
	e.progressConnDelta(1)
	defer e.progressConnDelta(-1)
	return fn()
}

func (e *Executor) progressPhase(phase string) {
	if e.progress != nil {
		e.progress.Phase(phase)
	}
}

// detectTools probes the configured programs for availability.
func (e *Executor) detectTools() planner.Tools {
	found := func(name string) bool {
		_, err := exec.LookPath(name)
		return err == nil
	}
	return planner.Tools{
		Rsync: found(e.progs.rsync()),
	}
}

// requireSSH fails when the ssh program is missing: every remote operation
// (manifest, mkdir, and the rsync transport) depends on it.
func (e *Executor) requireSSH() error {
	if _, err := exec.LookPath(e.progs.ssh()); err != nil {
		return fmt.Errorf("executor: ssh is required but %q was not found in PATH", e.progs.ssh())
	}
	return nil
}

// lockDestination acquires the destination-scoped lock for dest.
func (e *Executor) lockDestination(dest state.Destination) (*state.Lock, error) {
	lock, err := e.store.LockDestination(dest)
	if err != nil {
		return nil, err
	}
	return lock, nil
}

// journalStage is the default saveFn: it stages the run in the run's
// journal, opening the journal on first use. The caller holds runMu.
func (e *Executor) journalStage(r *state.Run) func() error {
	if e.journal == nil {
		j, err := e.store.Journal(r.ID)
		if err != nil {
			return func() error { return err }
		}
		e.journal = j
	}
	return e.journal.Stage(r)
}

// closeJournal folds the run's journal into a single snapshot. It runs
// after every stage has returned and before the destination lock is
// released, so no other process can be writing the run. A failure leaves
// the snapshot and journal on disk as a valid pair that the next load
// replays, so it is only a warning.
func (e *Executor) closeJournal() {
	e.runMu.Lock()
	j := e.journal
	e.journal = nil
	e.runMu.Unlock()
	if j == nil || e.skipJournalClose {
		return
	}
	if err := j.Close(); err != nil {
		e.warnf("compact run state: %v (the journaled state remains valid)", err)
	}
}

// stageRunLocked stages the run for persistence; the caller must hold runMu
// and must call the returned wait with runMu released.
func (e *Executor) stageRunLocked() func() error {
	id := e.run.ID
	wait := e.saveFn(e.run)
	return func() error {
		if err := wait(); err != nil {
			return fmt.Errorf("executor: save run %s: %w", id, err)
		}
		return nil
	}
}

// saveRun persists the run: it stages the current state under the run
// mutex and returns once that state is durable. Callers must treat an
// error as fatal for the current operation: a transfer whose intent or
// outcome could not be recorded must not start or be reported as finished.
// Every in-memory change made before the call is covered, including other
// goroutines' changes that were not yet staged.
func (e *Executor) saveRun() error {
	e.runMu.Lock()
	wait := e.stageRunLocked()
	e.runMu.Unlock()
	return wait()
}

// transitionTasks applies mutate to every task and persists the whole run
// exactly once. runMu is held across the mutation and the staging of the
// save, so a concurrent batch goroutine can never interleave between them
// and the staged record holds the complete transition (one journal record
// is all-or-nothing on disk). transitionTasks returns only after that
// record is durable. If the save fails, every task's previous
// Status/Attempts/Error is restored in memory and the error is returned: a
// partially committed transition is impossible, on disk or in memory. The
// tasks belong to the calling stage, so no other goroutine acts on their
// transitional values while the commit is in flight.
func (e *Executor) transitionTasks(tasks []*state.Task, mutate func(*state.Task)) error {
	e.runMu.Lock()
	type snapshot struct {
		status   state.Status
		attempts int
		err      string
	}
	snaps := make([]snapshot, len(tasks))
	for i, t := range tasks {
		snaps[i] = snapshot{t.Status, t.Attempts, t.Error}
		mutate(t)
	}
	wait := e.stageRunLocked()
	e.runMu.Unlock()
	if err := wait(); err != nil {
		e.runMu.Lock()
		for i, t := range tasks {
			t.Status, t.Attempts, t.Error = snaps[i].status, snaps[i].attempts, snaps[i].err
		}
		e.runMu.Unlock()
		return err
	}
	return nil
}

// tasksAt resolves task indexes to task pointers.
func (e *Executor) tasksAt(idxs []int) []*state.Task {
	e.runMu.Lock()
	defer e.runMu.Unlock()
	out := make([]*state.Task, 0, len(idxs))
	for _, i := range idxs {
		out = append(out, &e.run.Tasks[i])
	}
	return out
}

// markBatchRunning marks every task running with one incremented attempt
// count and persists the whole batch in a single save. The subprocess for
// the batch must not start when this returns an error.
func (e *Executor) markBatchRunning(tasks []*state.Task) error {
	return e.transitionTasks(tasks, func(t *state.Task) {
		t.Status = state.StatusRunning
		t.Attempts++
		t.Error = ""
	})
}

// failBatch marks every task failed with the same message in one save.
func (e *Executor) failBatch(tasks []*state.Task, msg string) error {
	return e.transitionTasks(tasks, func(t *state.Task) {
		t.Status = state.StatusFailed
		t.Error = msg
	})
}

// collectManifest runs one batched SSH manifest collection. The boolean
// reports whether the destination state is authoritative: true with a
// populated or legitimately empty map (the destination directory exists or
// was proven absent), false on any collection failure.
func (e *Executor) collectManifest(ctx context.Context, dest target.Destination, ipv6 bool) (map[string]discovery.RemoteEntry, bool, error) {
	argv, err := discovery.ManifestCommandProgPort(e.progs.ssh(), dest, ipv6, e.sshPort(), e.auxSSHOptions(dest)...)
	if err != nil {
		return nil, false, err
	}
	var stdout, stderr strings.Builder
	err = e.withConnection(func() error {
		return e.runAux(ctx, process.Spec{
			Name:   argv[0],
			Args:   argv[1:],
			Env:    e.cfg.Env,
			Stdout: &stdout,
			Stderr: &stderr,
		})
	})
	if err != nil {
		var exitErr *process.ExitError
		if errors.As(err, &exitErr) && exitErr.Code == discovery.ManifestExitNoSuchDir {
			// The destination directory does not exist: every source
			// file is authoritatively new.
			return map[string]discovery.RemoteEntry{}, true, nil
		}
		detail := strings.TrimSpace(stderr.String())
		if detail != "" {
			return nil, false, fmt.Errorf("executor: remote manifest collection failed: %w (%s)", err, firstLine(detail))
		}
		return nil, false, fmt.Errorf("executor: remote manifest collection failed: %w", err)
	}
	m, err := discovery.CollectManifest(strings.NewReader(stdout.String()))
	if err != nil {
		return nil, false, fmt.Errorf("executor: remote manifest collection failed: %w", err)
	}
	return m, true, nil
}

// collectRemoteSource discovers the remote source in one SSH call: either
// every non-directory entry under a directory root, or the single file the
// operand names. It returns the normalized root (the tree, or a single
// file's parent directory) and the file base name for single-file sources.
// A missing source is a hard error, unlike a missing upload destination,
// which is an authoritative empty destination.
func (e *Executor) collectRemoteSource(ctx context.Context, source target.Destination, ipv6 bool) (root, file string, entries []discovery.Entry, err error) {
	argv, err := discovery.SourceManifestCommandProgPort(e.progs.ssh(), source, ipv6, e.sshPort(), e.auxSSHOptions(source)...)
	if err != nil {
		return "", "", nil, err
	}
	argv = e.noPromptArgv(argv)
	var stdout, stderr strings.Builder
	runErr := e.withConnection(func() error {
		return e.runAux(ctx, process.Spec{Name: argv[0], Args: argv[1:], Env: e.cfg.Env, Stdout: &stdout, Stderr: &stderr})
	})
	if runErr != nil {
		var exitErr *process.ExitError
		if errors.As(runErr, &exitErr) && exitErr.Code == discovery.ManifestExitNoSuchDir {
			if detail := strings.TrimSpace(stderr.String()); detail != "" {
				return "", "", nil, fmt.Errorf("executor: remote source %q: %s", source.Path, firstLine(detail))
			}
			return "", "", nil, fmt.Errorf("executor: remote source %q does not exist", source.Path)
		}
		detail := strings.TrimSpace(stderr.String())
		if detail != "" {
			return "", "", nil, fmt.Errorf("executor: remote source discovery failed: %w (%s)", runErr, firstLine(detail))
		}
		return "", "", nil, fmt.Errorf("executor: remote source discovery failed: %w", runErr)
	}
	mode, entries, perr := discovery.CollectRemoteSourceManifest(strings.NewReader(stdout.String()))
	if perr != nil {
		return "", "", nil, fmt.Errorf("executor: remote source discovery failed: %w", perr)
	}
	if mode == discovery.SourceModeFile {
		base := path.Base(source.Path)
		if len(entries) != 1 || entries[0].Path != base {
			return "", "", nil, fmt.Errorf("executor: remote single-file source %q reported an unexpected entry set", source.Path)
		}
		return path.Dir(source.Path), base, entries, nil
	}
	return source.Path, "", entries, nil
}

// collectLocalManifest gathers local destination metadata for download
// planning and verification. Non-regular entries are represented as known
// conflicts so the planner never treats their paths as safely new.
func collectLocalManifest(root string) (map[string]discovery.RemoteEntry, error) {
	if _, err := os.Stat(root); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return map[string]discovery.RemoteEntry{}, nil
		}
		return nil, err
	}
	out := make(map[string]discovery.RemoteEntry)
	err := discovery.Walk(root, func(entry discovery.Entry) error {
		if entry.Err != nil {
			return entry.Err
		}
		if entry.Kind == discovery.KindFile {
			out[entry.Path] = discovery.RemoteEntry{Path: entry.Path, Size: entry.Size, ModTime: entry.ModTime}
		} else {
			out[entry.Path] = discovery.RemoteEntry{Path: entry.Path, Size: -1}
		}
		return nil
	})
	return out, err
}

// mkdirRemoteParents creates the given absolute remote directories with one
// batched ssh mkdir -p call.
func (e *Executor) mkdirRemoteParents(ctx context.Context, dest target.Destination, ipv6 bool, dirs []string) error {
	if len(dirs) == 0 {
		return nil
	}
	argv, err := discovery.MkdirCommandProgPort(e.progs.ssh(), dest, ipv6, e.sshPort(), dirs, e.auxSSHOptions(dest)...)
	if err != nil {
		return err
	}
	argv = e.noPromptArgv(argv)
	var stderr strings.Builder
	if err := e.withConnection(func() error {
		return e.runAux(ctx, process.Spec{
			Name:   argv[0],
			Args:   argv[1:],
			Env:    e.cfg.Env,
			Stderr: &stderr,
		})
	}); err != nil {
		detail := strings.TrimSpace(stderr.String())
		if detail != "" {
			return fmt.Errorf("executor: create remote directories: %w (%s)", err, firstLine(detail))
		}
		return fmt.Errorf("executor: create remote directories: %w", err)
	}
	return nil
}

// sshPort returns the immutable run port after a run exists and the fresh
// invocation port during planning. Resume therefore cannot silently fall
// back to the current process defaults.
func (e *Executor) sshPort() int {
	if e.run != nil {
		return e.run.Config.Port
	}
	return e.cfg.Port
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	return s
}

// PlanOutcome is the result of a plan-only invocation.
type PlanOutcome struct {
	// Direction identifies upload or download for accurate reporting.
	Direction target.Direction
	// SourceRoot is the normalized absolute source root: the tree root, or
	// the parent directory of a single-file source.
	SourceRoot string
	// SourceFile is the single-file source base name, empty for tree runs.
	SourceFile string
	// ResumeRunID names an interrupted run for the same job that a copy or
	// sync would resume instead of planning fresh.
	ResumeRunID string
	// Result is the planner assignment.
	Result *planner.Result
	// ManifestKnown reports whether the destination metadata is
	// authoritative; false means the conservative all-rsync fallback was
	// planned.
	ManifestKnown bool
	// ManifestErr explains why the destination metadata is unknown.
	ManifestErr error
	// Tools reports detected tool availability.
	Tools planner.Tools
	// LogicalBytes sums the sizes of all pending decisions: the data
	// volume a real sync would read from the source. It is not a network
	// traffic estimate.
	LogicalBytes int64
}

// Plan discovers the source, collects the remote manifest (falling back to
// unknown destination state), and computes the disjoint backend assignment
// without persisting or transferring anything.
func Plan(ctx context.Context, cfg Config) (*PlanOutcome, error) {
	if err := cfg.validateFull(); err != nil {
		return nil, err
	}
	// A plan runs one manifest ssh command; a multiplexing master would only
	// add processes, so plan never starts one.
	cfg.SSHMux = sshmux.ModeOff
	e, err := newExecutor(cfg)
	if err != nil {
		return nil, err
	}
	defer e.closeRemote(context.Background())
	out, err := e.planPhase(ctx)
	if err != nil {
		return nil, err
	}
	// Tell the operator when copy/sync would continue an interrupted run
	// instead of using this plan.
	if !cfg.Fresh {
		if id, found, merr := e.findResumableMatch(); merr == nil && found {
			out.ResumeRunID = id
		}
	}
	return out, nil
}

// warnConnectionPeak reports, without failing, when the planned parallel work
// asks for more concurrent SSH connections than the guidance value. The check
// is advisory: --jobs and --streams are the operator's choice, so a wide plan
// proceeds, but a typo that would open hundreds of connections is visible.
// The native-large stage shares one session pool capped at
// multistream.MaxSFTPStreams, so the warning names that cap. Both numbers
// count long-lived connections (SFTP sessions, rsync transports); the short
// per-file ssh commands (mtime, identity checks) come on top.
func (e *Executor) warnConnectionPeak(large, sftpSmall, small, conservative int) {
	jobs := max(e.cfg.Jobs, 1)
	streams := max(e.cfg.Streams, 1)
	largeAtOnce := min(large, jobs)
	requested := largeAtOnce * streams
	peak := connectionPeak(large, sftpSmall, small, conservative, e.cfg.Jobs, e.cfg.Streams)
	switch {
	case requested > nativePoolSessions(large, jobs, streams):
		e.warnf("plan asks for %d concurrent SSH connections (%d large file(s) × %d stream(s) per job); the native stage shares at most %d SFTP sessions across those files (short per-file ssh commands not counted); continuing as requested",
			requested, largeAtOnce, streams, nativePoolSessions(large, jobs, streams))
	case peak > MaxSSHConnections:
		e.warnf("plan can hold up to %d concurrent SSH connections for SFTP sessions and rsync transports (%d large file(s) × %d stream(s) per job; short per-file ssh commands not counted); continuing as requested",
			peak, largeAtOnce, streams)
	}
}

// connectionPeak computes the worst-case concurrent SSH connections of one
// run from its parallel work. The new-file stages may overlap (see
// overlap.go): their peak is the sum of the native-large pool
// (nativePoolSessions: concurrent large files × streams per file, capped at
// multistream.MaxSFTPStreams), the native-small pool (one session per
// concurrent file), and the small-file stage (one ssh per concurrent rsync
// batch), held to the overlap budget min(jobs × streams, MaxSSHConnections).
// That budget is never below what one of those stages needs alone, so the
// sequential order (used when ssh may prompt) peaks no higher. The
// conservative rsync stage runs after them on its own.
func connectionPeak(large, sftpSmall, small, conservative, jobs, streams int) int {
	jobs = max(jobs, 1)
	streams = max(streams, 1)
	group := nativePoolSessions(large, jobs, streams) + nativePoolSessions(sftpSmall, jobs, 1) + min(small, jobs)
	peak := min(group, overlapBudget(jobs, streams))
	if p := min(conservative, jobs); p > peak {
		peak = p
	}
	return peak
}

// plannedPeak counts the parallel work of a fresh plan.
func (e *Executor) plannedPeak(out *PlanOutcome) (large, sftpSmall, small, conservative int) {
	for _, d := range out.Result.Decisions {
		if d.Status != planner.StatusPending {
			continue
		}
		switch d.Backend {
		case state.BackendMSCP:
			large++
		case state.BackendSFTP:
			sftpSmall++
		case state.BackendFPSync:
			small++
		case state.BackendRsync:
			conservative++
		}
	}
	return large, sftpSmall, small, conservative
}

// warnRunConnectionPeak is the resume-time counterpart of warnConnectionPeak,
// using the tasks that will run again.
func (e *Executor) warnRunConnectionPeak(run *state.Run) {
	large, sftpSmall, small, conservative := 0, 0, 0, 0
	for _, t := range run.Tasks {
		switch t.Status {
		case state.StatusPending, state.StatusFailed, state.StatusRunning:
		default:
			continue
		}
		switch t.Backend {
		case state.BackendMSCP:
			large++
		case state.BackendSFTP:
			sftpSmall++
		case state.BackendFPSync:
			small++
		case state.BackendRsync:
			conservative++
		}
	}
	e.warnConnectionPeak(large, sftpSmall, small, conservative)
}

// planPhase performs discovery, manifest collection, and planning.
func (e *Executor) planPhase(ctx context.Context) (*PlanOutcome, error) {
	if _, err := e.ensureRemote(ctx); err != nil {
		if ierr := planningInterrupted(ctx, "remote session setup", err); ierr != nil {
			return nil, ierr
		}
		return nil, err
	}
	tools := e.detectTools()
	var entries []discovery.Entry
	if e.cfg.direction() == target.RemoteToLocal {
		root, file, entries, err := e.remote.SourceManifest(ctx)
		if err != nil {
			if ierr := planningInterrupted(ctx, "remote source discovery", err); ierr != nil {
				return nil, ierr
			}
			return nil, err
		}
		if e.cfg.Mirror && file != "" {
			return nil, fmt.Errorf("%w: mirror sync needs a directory source; a single remote file is copied point-to-point (use copy)", ErrInvalidConfig)
		}
		dest, err := collectLocalManifest(e.cfg.SourceDir)
		if err != nil {
			return nil, fmt.Errorf("executor: scan local destination: %w", err)
		}
		result, err := planner.Plan(entries, dest, planner.Config{Backend: e.cfg.Backend, Threshold: e.cfg.LargeThreshold, Tools: tools})
		if err != nil {
			return nil, err
		}
		out := &PlanOutcome{Direction: e.cfg.direction(), Result: result, ManifestKnown: true, Tools: tools, SourceRoot: root, SourceFile: file}
		for _, d := range result.Decisions {
			if d.Status == planner.StatusPending {
				out.LogicalBytes += d.Size
			}
		}
		e.warnConnectionPeak(e.plannedPeak(out))
		if err := e.precheckDaemon(out); err != nil {
			return nil, err
		}
		return out, nil
	}
	srcAbs, err := filepath.Abs(e.cfg.SourceDir)
	if err != nil {
		return nil, fmt.Errorf("executor: resolve source path: %w", err)
	}
	if e.cfg.SourceFile != "" {
		// A single-file source: the plan contains exactly that one file,
		// relative to its parent directory (the normalized root).
		fi, err := os.Stat(filepath.Join(srcAbs, e.cfg.SourceFile))
		if err != nil {
			return nil, fmt.Errorf("executor: source %q: %w", filepath.Join(srcAbs, e.cfg.SourceFile), err)
		}
		entries = append(entries, discovery.Entry{
			Path:    e.cfg.SourceFile,
			Size:    fi.Size(),
			ModTime: fi.ModTime().UTC(),
			Kind:    discovery.KindFile,
		})
	} else if err := discovery.Walk(srcAbs, func(en discovery.Entry) error {
		entries = append(entries, en)
		return nil
	}); err != nil {
		return nil, err
	}
	var dest map[string]discovery.RemoteEntry
	known := false
	m, mok, merr := e.remote.DestManifest(ctx)
	// A cancelled manifest collection is not "manifest unavailable": the
	// conservative plan it would select is a capability verdict, and
	// recording it would make the resumed run use rsync for everything.
	if ierr := planningInterrupted(ctx, "destination manifest collection", merr); ierr != nil {
		return nil, ierr
	}
	switch {
	case merr != nil && e.cfg.Backend == state.BackendMSCP:
		// A forced native large-file transfer must never write a file whose
		// destination state is unknown.
		return nil, fmt.Errorf("executor: --backend mscp requires destination metadata: %w", merr)
	case merr != nil:
		e.warnf("remote manifest unavailable; planning conservatively (all files via rsync): %v", merr)
	default:
		dest, known = m, mok
	}
	result, err := planner.Plan(entries, dest, planner.Config{
		Backend:   e.cfg.Backend,
		Threshold: e.cfg.LargeThreshold,
		Tools:     tools,
	})
	if err != nil {
		return nil, err
	}
	out := &PlanOutcome{Direction: e.cfg.direction(), Result: result, ManifestKnown: known, ManifestErr: merr, Tools: tools, SourceRoot: srcAbs, SourceFile: e.cfg.SourceFile}
	for _, d := range result.Decisions {
		if d.Status == planner.StatusPending {
			out.LogicalBytes += d.Size
		}
	}
	e.warnConnectionPeak(e.plannedPeak(out))
	if err := e.precheckDaemon(out); err != nil {
		return nil, err
	}
	return out, nil
}

// buildRun creates the persisted run document from a plan.
func (e *Executor) buildRun(out *PlanOutcome) (*state.Run, error) {
	id, err := state.NewID()
	if err != nil {
		return nil, err
	}
	srcAbs, err := filepath.Abs(e.cfg.SourceDir)
	if err != nil {
		return nil, fmt.Errorf("executor: resolve source path: %w", err)
	}
	direction := e.cfg.direction()
	// SSH runs never carry daemon fields; daemon runs record the exact
	// configured values (including an explicit port zero = ephemeral).
	transport := e.effectiveTransport()
	daemonPort, daemonTransport, daemonBootstrap, remoteCatsyncd := 0, "", "", ""
	daemonListen, daemonAddr := "", ""
	if transport == "daemon" {
		daemonPort = e.daemonPort()
		daemonTransport = e.daemonTransport()
		daemonBootstrap = e.daemonBootstrap()
		remoteCatsyncd = e.remoteCatsyncdName()
		daemonListen = e.cfg.DaemonListen
		daemonAddr = e.cfg.DaemonAddr
	}
	run := &state.Run{
		ID:      id,
		WorkDir: srcAbs,
		Config: state.Config{
			Direction:       state.Direction(direction),
			Backend:         e.cfg.Backend,
			DryRun:          e.cfg.DryRun,
			Mirror:          e.cfg.Mirror,
			IPv6:            e.cfg.IPv6,
			Port:            e.cfg.Port,
			Verify:          e.cfg.Verify,
			Jobs:            e.cfg.Jobs,
			Streams:         e.cfg.Streams,
			LargeThreshold:  e.cfg.LargeThreshold,
			Transport:       transport,
			DaemonPort:      daemonPort,
			DaemonTransport: daemonTransport,
			DaemonBootstrap: daemonBootstrap,
			RemoteCatsyncd:  remoteCatsyncd,
			DaemonListen:    daemonListen,
			DaemonAddr:      daemonAddr,
		},
		Status:    state.StatusPending,
		CreatedAt: time.Now().UTC(),
	}
	root := out.SourceRoot
	if root == "" {
		root = srcAbs
	}
	if direction == target.RemoteToLocal {
		run.Source = state.Source{User: e.cfg.Dest.User, Host: e.cfg.Dest.Host, Path: root, File: out.SourceFile}
		run.Destination = state.Destination{Path: srcAbs}
	} else {
		run.Source = state.Source{Path: root, File: out.SourceFile}
		run.Destination = state.Destination{User: e.cfg.Dest.User, Host: e.cfg.Dest.Host, Path: e.cfg.Dest.Path}
	}
	for _, d := range out.Result.Decisions {
		t := state.Task{
			Path:     d.Path,
			Size:     d.Size,
			ModTime:  d.ModTime,
			DestSize: -1,
			Backend:  d.Backend,
		}
		switch d.Status {
		case planner.StatusPending:
			t.Status = state.StatusPending
		case planner.StatusSkipped:
			t.Status = state.StatusSkipped
		default: // unsupported
			// Keep unsupported distinct from skipped: the entry needs
			// transfer but the MVP cannot do it.
			t.Status = state.StatusUnsupported
			t.Error = d.Reason
		}
		run.Tasks = append(run.Tasks, t)
	}
	return run, nil
}

// Sync plans and executes a fresh run.
func Sync(ctx context.Context, cfg Config) (*state.Run, error) {
	return syncWith(ctx, cfg, nil)
}

// syncWith implements Sync and lets tests prepare the executor (for example
// to inject persistence failures) before any state is written.
func syncWith(ctx context.Context, cfg Config, prepare func(*Executor)) (*state.Run, error) {
	if err := cfg.validateFull(); err != nil {
		return nil, err
	}
	e, err := newExecutor(cfg)
	if err != nil {
		return nil, err
	}
	if prepare != nil {
		prepare(e)
	}
	defer e.closeRemote(context.Background())
	// Same source, destination, direction, and command means the same job: if
	// an interrupted run for it exists, continue that run instead of planning
	// and transferring its work again.
	if !cfg.Fresh && !cfg.DryRun {
		if id, found, err := e.findResumableMatch(); err != nil {
			return nil, err
		} else if found {
			e.logf("resuming interrupted run %s for this source and destination (use --fresh to start over)", id)
			return resumeWith(ctx, cfg, id, nil)
		}
	}
	lockDest := state.Destination{User: cfg.Dest.User, Host: cfg.Dest.Host, Path: cfg.Dest.Path}
	if cfg.direction() == target.RemoteToLocal {
		lockDest = state.Destination{Path: cfg.SourceDir}
	}
	lock, err := e.lockDestination(lockDest)
	if err != nil {
		return nil, err
	}
	defer func() { _ = lock.Unlock() }()
	defer e.closeJournal()

	out, err := e.planPhase(ctx)
	if err != nil {
		return nil, err
	}
	run, err := e.buildRun(out)
	if err != nil {
		return nil, err
	}
	e.run = run
	run.Status = state.StatusRunning
	if err := e.saveRun(); err != nil {
		return run, err
	}
	e.logf("run %s: planned %d task(s)", run.ID, len(run.Tasks))
	if cfg.DryRun {
		if cfg.Mirror {
			if err := e.mirrorPreview(ctx); err != nil {
				return run, err
			}
		}
		now := time.Now().UTC()
		run.Status = state.StatusCompleted
		run.FinishedAt = &now
		if err := e.saveRun(); err != nil {
			return run, err
		}
		e.logf("run %s: dry run complete; no data was transferred", run.ID)
		return run, nil
	}
	e.startProgress()
	if cfg.direction() == target.RemoteToLocal {
		if err := os.MkdirAll(cfg.SourceDir, 0o755); err != nil {
			return run, fmt.Errorf("executor: create local destination: %w", err)
		}
	}
	err = e.execute(ctx)
	return run, err
}

// Resume continues a persisted run (the given ID, or the latest resumable
// run when id is empty) with the run's recorded immutable configuration.
func Resume(ctx context.Context, cfg Config, id string) (*state.Run, error) {
	return resumeWith(ctx, cfg, id, nil)
}

// resumeWith implements Resume with a test preparation hook.
func resumeWith(ctx context.Context, cfg Config, id string, prepare func(*Executor)) (*state.Run, error) {
	if err := cfg.validateResume(); err != nil {
		return nil, err
	}
	e, err := newExecutor(cfg)
	if err != nil {
		return nil, err
	}
	if prepare != nil {
		prepare(e)
	}
	defer e.closeRemote(context.Background())
	var run *state.Run
	if id == "" {
		run, err = e.latestResumable()
	} else {
		run, _, err = e.store.LoadAndRecover(id)
	}
	if err != nil {
		return nil, err
	}
	if !run.Resumable() {
		return run, fmt.Errorf("%w: %s (status %s, no pending or failed tasks)", ErrNotResumable, run.ID, run.Status)
	}
	// Concurrency overrides: the chunk plan, temp path, and checkpoint
	// contract are independent of how many jobs and streams run, so a resume
	// may change them (for example to use more streams on a faster network).
	// The values are validated below and persisted, so later resumes keep
	// them. Zero means "keep the recorded value".
	if cfg.Jobs > 0 {
		run.Config.Jobs = cfg.Jobs
	}
	if cfg.Streams > 0 {
		run.Config.Streams = cfg.Streams
	}
	applyDaemonOverrides(run, cfg)
	// The recorded configuration is authoritative for the transfer
	// strategy, but the current invocation's program overrides are what
	// Resume will actually execute, so they must pass the same validation
	// a fresh sync applies (notably the rsync -e transport check).
	direction := target.Direction(run.Config.Direction.Effective())
	localDir := run.Source.Path
	remote := target.Destination{User: run.Destination.User, Host: run.Destination.Host, Path: run.Destination.Path}
	if direction == target.RemoteToLocal {
		localDir = run.Destination.Path
		remote = target.Destination{User: run.Source.User, Host: run.Source.Host, Path: run.Source.Path}
	}
	rc := Config{
		Direction:       direction,
		SourceDir:       localDir,
		Dest:            remote,
		Backend:         run.Config.Backend,
		Mirror:          run.Config.Mirror,
		Verify:          run.Config.Verify,
		Jobs:            run.Config.Jobs,
		Streams:         run.Config.Streams,
		LargeThreshold:  run.Config.LargeThreshold,
		Port:            run.Config.Port,
		StateDir:        cfg.StateDir,
		Programs:        cfg.Programs,
		Env:             cfg.Env,
		Transport:       run.Config.Transport,
		DaemonPort:      run.Config.DaemonPort,
		DaemonTransport: run.Config.DaemonTransport,
		DaemonBootstrap: run.Config.DaemonBootstrap,
		RemoteCatsyncd:  run.Config.RemoteCatsyncd,
		DaemonListen:    run.Config.DaemonListen,
		DaemonAddr:      run.Config.DaemonAddr,
	}
	if err := rc.validateFull(); err != nil {
		return run, fmt.Errorf("executor: run %s configuration no longer valid: %w", run.ID, err)
	}
	e.warnRunConnectionPeak(run)
	if direction == target.LocalToRemote {
		if _, err := target.ValidateSource(run.Source.Path); err != nil {
			return run, fmt.Errorf("executor: run %s source: %w", run.ID, err)
		}
	} else if _, err := target.ValidateLocalDestination(run.Destination.Path); err != nil {
		return run, fmt.Errorf("executor: run %s destination: %w", run.ID, err)
	}
	e.run = run
	lock, err := e.lockDestination(run.Destination)
	if err != nil {
		return run, err
	}
	defer func() { _ = lock.Unlock() }()
	defer e.closeJournal()
	// Resolve the transport before any stage runs; the daemon transport must
	// also bootstrap and pass every precheck before the effective
	// configuration is persisted, so a precheck failure never rewrites the
	// recorded run.
	if _, err := e.ensureRemote(ctx); err != nil {
		return run, err
	}
	if e.effectiveTransport() == "daemon" {
		if _, err := e.ensureRemote(ctx); err != nil {
			return run, err
		}
		if err := e.precheckDaemonRun(run); err != nil {
			return run, err
		}
		if err := e.saveRun(); err != nil {
			return run, err
		}
	}
	if direction == target.RemoteToLocal {
		if err := os.MkdirAll(run.Destination.Path, 0o755); err != nil {
			return run, fmt.Errorf("executor: create local destination: %w", err)
		}
	}

	// Files already complete at the destination are recorded before any
	// stage runs, so a resume never re-transfers them.
	e.reconcileAlreadyPresent(ctx)

	// A crash between persisting completion and checkpoint cleanup leaves a
	// completed task referencing a file. Retire those now; this cannot lose
	// progress because completed is already durable.
	if err := e.retireCompletedCheckpoints(ctx); err != nil {
		return run, err
	}

	run.Status = state.StatusRunning
	run.Error = ""
	run.FinishedAt = nil
	if err := e.saveRun(); err != nil {
		return run, err
	}
	e.logf("run %s: resuming", run.ID)
	e.startProgress()
	err = e.execute(ctx)
	return run, err
}

// requestedSource renders the source endpoint this invocation asks for, in the
// same canonical form a recorded run uses (a single file keeps its name).
func (e *Executor) requestedSource() (string, bool) {
	if e.cfg.direction() == target.RemoteToLocal {
		if e.cfg.Dest.Host == "" || e.cfg.Dest.Path == "" {
			return "", false
		}
		d := target.Destination{User: e.cfg.Dest.User, Host: e.cfg.Dest.Host, Path: e.cfg.Dest.Path}
		return d.String(), true
	}
	for _, field := range []string{e.cfg.SourceDir, e.cfg.SourceFile} {
		if strings.ContainsRune(field, 0) {
			return "", false
		}
	}
	src := filepath.Clean(e.cfg.SourceDir)
	if e.cfg.SourceFile != "" {
		src = filepath.Join(src, e.cfg.SourceFile)
	}
	return src, true
}

// requestedDestination renders the destination endpoint of this invocation.
func (e *Executor) requestedDestination() string {
	if e.cfg.direction() == target.RemoteToLocal {
		return filepath.Clean(e.cfg.SourceDir)
	}
	d := target.Destination{User: e.cfg.Dest.User, Host: e.cfg.Dest.Host, Path: e.cfg.Dest.Path}
	return d.String()
}

// findResumableMatch reports the most recently updated interrupted run that
// describes the same job: same direction, same source, same destination, and
// the same command (copy versus mirror sync). Reusing it keeps its checkpoint,
// temporary object, and completed tasks.
func (e *Executor) findResumableMatch() (string, bool, error) {
	wantSource, ok := e.requestedSource()
	if !ok {
		return "", false, nil
	}
	wantDest := e.requestedDestination()
	wantMirror := e.cfg.Mirror
	runs, err := e.store.List()
	if err != nil {
		if errors.Is(err, state.ErrNoRuns) {
			return "", false, nil
		}
		return "", false, err
	}
	var best *state.Run
	for _, r := range runs {
		loaded, _, lerr := e.store.LoadAndRecover(r.ID)
		if lerr != nil {
			continue
		}
		if !loaded.Resumable() || loaded.Config.Mirror != wantMirror {
			continue
		}
		if target.Direction(loaded.Config.Direction.Effective()) != e.cfg.direction() {
			continue
		}
		if loaded.Source.String() != wantSource || loaded.Destination.String() != wantDest {
			continue
		}
		if best == nil || loaded.UpdatedAt.After(best.UpdatedAt) {
			best = loaded
		}
	}
	if best == nil {
		return "", false, nil
	}
	return best.ID, true, nil
}

// latestResumable returns the most recently updated run that still has
// work, recovering interrupted state as it goes. It distinguishes an empty
// state directory (state.ErrNoRuns) from runs that merely have nothing to
// resume (ErrNotResumable).
func (e *Executor) latestResumable() (*state.Run, error) {
	runs, err := e.store.List()
	if err != nil {
		return nil, err
	}
	if len(runs) == 0 {
		return nil, state.ErrNoRuns
	}
	var best *state.Run
	for _, r := range runs {
		loaded, _, err := e.store.LoadAndRecover(r.ID)
		if err != nil {
			return nil, err
		}
		if !loaded.Resumable() {
			continue
		}
		if best == nil || loaded.UpdatedAt.After(best.UpdatedAt) ||
			(loaded.UpdatedAt.Equal(best.UpdatedAt) && loaded.ID > best.ID) {
			best = loaded
		}
	}
	if best == nil {
		return nil, fmt.Errorf("%w: no run has pending or failed tasks", ErrNotResumable)
	}
	return best, nil
}

// authRetryLimit bounds interactive re-authentication attempts per stage, so a
// persistent misconfiguration cannot loop forever.
const authRetryLimit = 5

// isAuthFailure reports whether err is an ssh authentication rejection that
// renewing credentials could fix. It accepts both the structured sentinel the
// native backend sets and the textual signature ssh/rsync print, because the
// process-based paths surface only stderr text.
func isAuthFailure(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, backend.ErrAuthentication) {
		return true
	}
	return backend.AuthFailure(err.Error())
}

// runStageWithAuthRetry runs one stage and, when it fails with an
// authentication error and interactive re-authentication is enabled, asks the
// operator to renew the credentials and retries the stage.
//
// Retrying is safe because stages are idempotent: in-flight work in a stage
// that failed keeps its sessions until it returns, completed files are
// recorded, native large files resume from their checkpoints, and rsync skips
// files whose size and mtime already match. Sessions that were already
// established keep transferring; only new connections need the renewed
// credentials.
func (e *Executor) runStageWithAuthRetry(ctx context.Context, name string, fn func(context.Context) error) error {
	return withResumeHint(e.runStageAuthLoop(ctx, name, fn))
}

// runStageAuthLoop is runStageWithAuthRetry without the final resume hint.
func (e *Executor) runStageAuthLoop(ctx context.Context, name string, fn func(context.Context) error) error {
	err := fn(ctx)
	for attempt := 1; err != nil && isAuthFailure(err) && e.cfg.AuthRetry > 0 && e.cfg.Prompt != nil && attempt <= authRetryLimit; attempt++ {
		if ctx.Err() != nil {
			return err
		}
		e.warnf("%s stage: ssh authentication failed: %v", name, err)
		ok, perr := e.cfg.Prompt("renew your SSH credentials (for example re-run ssh-add or issue a fresh certificate), then confirm to retry")
		if perr != nil {
			return err
		}
		if !ok {
			return err
		}
		e.revertAuthFailedTasks()
		e.logf("%s stage: retrying after re-authentication (attempt %d/%d)", name, attempt, authRetryLimit)
		err = fn(ctx)
	}
	return err
}

// revertAuthFailedTasks returns tasks failed by an authentication error to
// pending so the retried stage picks them up again.
func (e *Executor) revertAuthFailedTasks() {
	e.runMu.Lock()
	changed := false
	for i := range e.run.Tasks {
		t := &e.run.Tasks[i]
		if t.Status == state.StatusFailed && isAuthFailure(errors.New(t.Error)) {
			t.Status = state.StatusPending
			t.Error = ""
			changed = true
		}
	}
	e.runMu.Unlock()
	if changed {
		if err := e.saveRun(); err != nil {
			e.warnf("record tasks reverted after re-authentication: %v", err)
		}
	}
}

// execute runs the transfer stages, then mirror reconciliation (sync only),
// then verification, then finalization. The planner gives every path one
// owner, so no destination path ever has two writers. The new-file stages
// (native-small, parallel-rsync, native-large) run at the same time when
// the prompt-safety rule and the connection budget allow it (see
// overlap.go) and one after another otherwise; the conservative rsync
// stage, mirror reconciliation, and verification always run after all of
// them, in that order.
func (e *Executor) execute(ctx context.Context) (retErr error) {
	if e.effectiveTransport() == "daemon" {
		if err := e.ensureDaemonAgent(ctx); err != nil {
			return err
		}
	}
	if err := e.ensureDestinationRoot(ctx); err != nil {
		return e.finalize([]string{fmt.Sprintf("destination root: %v", err)})
	}
	defer func() {
		if e.progress != nil {
			e.progress.Finish(retErr == nil)
		}
	}()
	var errs []string
	var cause error
	record := func(label string, err error) {
		if cause == nil {
			cause = err
		}
		errs = append(errs, fmt.Sprintf("%s: %v", label, err))
		e.warnf("%s", errs[len(errs)-1])
	}
	interrupted := func(label string) error {
		ctxErr := fmt.Errorf("executor: %s: %w", label, ctx.Err())
		if ierr := e.interrupt(); ierr != nil {
			return fmt.Errorf("%w; %v", ctxErr, ierr)
		}
		return ctxErr
	}
	// A failed stage is recorded and the others still run; only the end of
	// the context stops the run.
	results := e.runNewFileStages(ctx)
	if ctx.Err() != nil {
		// Name the stage the cancellation stopped, like the historical
		// sequential loop did.
		name := ""
		for _, r := range results {
			if r.err != nil && (name == "" || errors.Is(r.err, ctx.Err())) {
				name = r.name
				if errors.Is(r.err, ctx.Err()) {
					break
				}
			}
		}
		if name != "" {
			return interrupted(name + " stage")
		}
	}
	for _, r := range results {
		if r.err != nil {
			record(r.name+" stage", r.err)
		}
	}
	// The conservative stage runs last among the transfer stages: it owns
	// the files native-large reroutes and sets implied directory attributes.
	e.progressPhase("rsync")
	e.hook("rsync", "start")
	err := e.runStageWithAuthRetry(ctx, "rsync", e.rsyncStage)
	e.hook("rsync", "end")
	if err != nil {
		if ctx.Err() != nil {
			return interrupted("rsync stage")
		}
		record("rsync stage", err)
	}
	// Deletion is a commit-like final reconciliation: never run it after a
	// failed transfer stage. Copy runs do not enter this stage at all.
	if len(errs) == 0 && e.run.Config.Mirror {
		e.progressPhase("mirror-reconcile")
		e.hook("mirror-reconcile", "start")
		err := e.runStageWithAuthRetry(ctx, "mirror-reconcile", e.mirrorStage)
		e.hook("mirror-reconcile", "end")
		if err != nil {
			if ctx.Err() != nil {
				return interrupted("mirror stage")
			}
			record("mirror stage", err)
		}
	}
	e.progressPhase("verification")
	e.hook("verification", "start")
	err = e.runStageWithAuthRetry(ctx, "verification", e.verifyStage)
	e.hook("verification", "end")
	if err != nil {
		if ctx.Err() != nil {
			return interrupted("verification")
		}
		record("verification", err)
	}
	// A late stage whose last step finished just as the run was cancelled
	// can return nil with work left (for example a command that completed
	// before the cancellation was seen). Such a run is interrupted, not
	// failed by finalize's never-transferred guard and never completed. A
	// run whose every task is done completes normally.
	if ctx.Err() != nil && e.unfinishedWork() {
		return interrupted("finalization")
	}
	if ferr := e.finalize(errs); ferr != nil {
		if cause != nil {
			// Keep the aggregate message and the structured first cause
			// (for example backend.ErrAuthentication) inspectable.
			return fmt.Errorf("%w; caused by: %w", ferr, cause)
		}
		return ferr
	}
	return nil
}

// unfinishedWork reports whether the run still has a task pending or
// running, or an outstanding mirror reconciliation.
func (e *Executor) unfinishedWork() bool {
	e.runMu.Lock()
	defer e.runMu.Unlock()
	if e.run.Config.Mirror && !e.run.MirrorReconciled {
		return true
	}
	for _, t := range e.run.Tasks {
		if t.Status == state.StatusPending || t.Status == state.StatusRunning {
			return true
		}
	}
	return false
}

// interrupt converts the run to its resumable interrupted form and saves.
// A save failure here is returned: an interrupted run whose recovery state
// was not recorded may look running on disk, which the next load repairs,
// but the caller must still see the persistence failure.
func (e *Executor) interrupt() error {
	e.runMu.Lock()
	changed := e.run.RecoverInterrupted()
	e.runMu.Unlock()
	if changed {
		if err := e.saveRun(); err != nil {
			return fmt.Errorf("executor: record interruption of run %s: %w", e.run.ID, err)
		}
	}
	e.warnf("interrupted; run %s is safe to resume", e.run.ID)
	return nil
}

// finalize sets the terminal run status from the accumulated stage errors
// and per-task outcomes and saves.
//
// Completion guard: a run is completed only when every planned task ended
// as completed, skipped (nothing to do), or unsupported (reported, never
// transferred). A task still pending or running after every stage means
// that no stage took it (for example work handed to a stage after that
// stage had run), so the run fails with that count instead, stays
// resumable, and the next resume transfers the remaining files. Dry runs
// never get here: they complete in syncWith with every task pending.
func (e *Executor) finalize(errs []string) error {
	e.runMu.Lock()
	failed, unfinished := 0, 0
	var unfinishedPaths []string
	for _, t := range e.run.Tasks {
		switch t.Status {
		case state.StatusFailed:
			failed++
		case state.StatusPending, state.StatusRunning:
			unfinished++
			unfinishedPaths = append(unfinishedPaths, t.Path)
		}
	}
	e.runMu.Unlock()
	// With a recorded stage error the run fails anyway, and its unfinished
	// tasks are normally that stage's (cancelled siblings, an interrupted batch).
	if unfinished > 0 && len(errs) == 0 {
		msg := fmt.Sprintf("%d task(s) were never transferred by any stage (%s); run 'catsync resume' to transfer them",
			unfinished, strings.Join(quoteAll(unfinishedPaths, 5), ", "))
		e.warnf("%s", msg)
		errs = append(errs, msg)
	}

	if len(errs) == 0 && failed == 0 {
		if e.run.Config.Mirror && !e.run.MirrorReconciled {
			return errors.New("executor: mirror reconciliation was not completed")
		}
		unsupported := 0
		e.runMu.Lock()
		now := time.Now().UTC()
		e.run.Status = state.StatusCompleted
		e.run.FinishedAt = &now
		e.run.Error = ""
		// Retire legacy helper artifacts in the same atomic save
		// as the completion: resume never reads them, and the fields stay
		// set on a failed or interrupted run for diagnostics.
		e.run.FPSyncRunID = ""
		e.run.FPSyncStateDir = ""
		e.run.FPSyncOutput = ""
		for _, t := range e.run.Tasks {
			if t.Status == state.StatusUnsupported {
				unsupported++
			}
		}
		e.runMu.Unlock()
		if err := e.saveRun(); err != nil {
			return err
		}
		// The completion gate passed and is persisted; only now are any
		// remaining checkpoint artifacts for this run retired.
		e.removeRunCheckpointDir()
		if unsupported > 0 {
			e.logf("run %s: completed with %d unsupported entrie(s) NOT transferred", e.run.ID, unsupported)
			e.warnf("run %s: %d source entrie(s) are unsupported (symlinks, special files, or scan errors) and were NOT transferred", e.run.ID, unsupported)
		} else {
			e.logf("run %s: completed", e.run.ID)
		}
		for _, warning := range e.finalWarnings {
			e.warnf("\n!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!\nWARNING: %s\n!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!", warning)
		}
		return nil
	}
	summary := fmt.Sprintf("%d task(s) failed", failed)
	if len(errs) > 0 {
		summary = strings.Join(errs, "; ") + "; " + summary
	}
	e.runMu.Lock()
	now := time.Now().UTC()
	e.run.Status = state.StatusFailed
	e.run.FinishedAt = &now
	e.run.Error = summary
	e.runMu.Unlock()
	if err := e.saveRun(); err != nil {
		return err
	}
	e.logf("run %s: failed: %s", e.run.ID, summary)
	return fmt.Errorf("executor: run %s: %s", e.run.ID, summary)
}

// statSource stats one task's source file with Lstat, requiring a regular
// file.
func (e *Executor) statSource(rel string) (os.FileInfo, error) {
	p := filepath.Join(e.run.Source.Path, filepath.FromSlash(rel))
	fi, err := os.Lstat(p)
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("no longer a regular file")
	}
	return fi, nil
}

// recheckBefore validates a task's source metadata against the plan
// immediately before transfer. On a mismatch the task is failed and the
// transfer must not run. A persistence error is returned so the stage stops
// instead of starting work whose intent is not on disk.
func (e *Executor) recheckBefore(t *state.Task) (bool, error) {
	fi, err := e.statSource(t.Path)
	if err != nil {
		if ferr := e.failTask(t, fmt.Sprintf("source revalidation failed: %v", err)); ferr != nil {
			return false, ferr
		}
		return false, nil
	}
	if fi.Size() != t.Size || !fi.ModTime().Equal(t.ModTime) {
		if ferr := e.failTask(t, "source changed since planning; start a new run"); ferr != nil {
			return false, ferr
		}
		return false, nil
	}
	return true, nil
}

// recheckAfter validates that the source stayed unchanged across the
// transfer. A changed source is a failed task, not a successful transfer.
func (e *Executor) recheckAfter(t *state.Task) (bool, error) {
	fi, err := e.statSource(t.Path)
	if err != nil {
		if ferr := e.failTask(t, fmt.Sprintf("source post-check failed: %v", err)); ferr != nil {
			return false, ferr
		}
		return false, nil
	}
	if fi.Size() != t.Size || !fi.ModTime().Equal(t.ModTime) {
		if ferr := e.failTask(t, "source changed during transfer; not marked completed"); ferr != nil {
			return false, ferr
		}
		return false, nil
	}
	return true, nil
}

// failTask marks a task failed and persists the run, returning any
// persistence error. It is the single-task form of failBatch.
func (e *Executor) failTask(t *state.Task, msg string) error {
	return e.failBatch([]*state.Task{t}, msg)
}

// pendingTasks returns the indexes of tasks that are pending or failed
// (retryable) and owned by backend b, in task order.
func (e *Executor) pendingTasks(b state.Backend) []int {
	e.runMu.Lock()
	defer e.runMu.Unlock()
	var out []int
	for i := range e.run.Tasks {
		t := &e.run.Tasks[i]
		if t.Backend == b && (t.Status == state.StatusPending || t.Status == state.StatusFailed) {
			out = append(out, i)
		}
	}
	return out
}

// markRunning marks a task running, increments its attempt count, and
// persists the run. It MUST succeed before the subprocess launches: a
// transfer whose running state could not be recorded would be invisible and
// unrecoverable after a crash. On failure the in-memory transition is
// rolled back and the error propagated to the stage, which must not start
// the subprocess. It is the single-task form of markBatchRunning.
func (e *Executor) markRunning(t *state.Task) error {
	return e.markBatchRunning([]*state.Task{t})
}

// retireCheckpoint clears a completed task's checkpoint reference and then
// removes the file, in crash-safe order:
//
//  1. The completed status was already persisted by completeTask, whose
//     save failure keeps the checkpoint intact.
//  2. The cleared reference is persisted before the file is removed. A
//     crash between the two steps leaves only a harmless orphan file; a
//     crash before the reference save leaves a completed task whose
//     checkpoint is still referenced, which resume's cleanup pass retires.
//  3. File removal is best-effort: an orphan checkpoint is harmless, while
//     a missing one for an unfinished task would force a full restart.
func (e *Executor) retireCheckpoint(t *state.Task) error {
	e.runMu.Lock()
	cp := t.Checkpoint
	if cp == "" {
		e.runMu.Unlock()
		return nil
	}
	t.Checkpoint = ""
	e.runMu.Unlock()
	if err := e.saveRun(); err != nil {
		e.runMu.Lock()
		t.Checkpoint = cp
		e.runMu.Unlock()
		return fmt.Errorf("executor: clear checkpoint reference for %q: %w", t.Path, err)
	}
	if err := os.Remove(cp); err != nil && !errors.Is(err, os.ErrNotExist) {
		e.warnf("remove checkpoint %s: %v", cp, err)
	}
	return nil
}

// reconcileAlreadyPresent marks pending or failed tasks whose destination
// entry already matches the plan (size and nanosecond mtime) as completed
// without transferring them. An interrupted run can leave a file fully
// written while its completion was never recorded — for example when the
// connection dropped during verification — and re-running the stage would
// transfer it again.
//
// This is the resume analogue of rsync's quick check and applies to every
// backend, including the native large-file stage: the immutable plan recorded
// the file as absent at planning time, so a destination entry that now matches
// the planned size and nanosecond mtime can only be this run's own interrupted
// write. A native task reconciled this way also has its leftover checkpoint and
// temporary object retired, because the published file is already live and no
// transfer remains.
//
// With a verification mode the match is not taken as proof: the tasks are
// handed to the verification stage instead (marked running in one save, as
// a stage leaves its transferred files), so a run interrupted during
// verification gets its size or SHA-256 check on resume rather than being
// completed by the metadata match alone. Their temps and checkpoints are
// then retired by the verification stage's completion.
//
// A failure to read the destination manifest is a warning, not a resume
// failure: the stages then simply do their normal work. A cancellation
// stops the pass; the tasks it has not reached keep their state.
func (e *Executor) reconcileAlreadyPresent(ctx context.Context) {
	e.runMu.Lock()
	var candidates []*state.Task
	for i := range e.run.Tasks {
		t := &e.run.Tasks[i]
		if t.Status != state.StatusPending && t.Status != state.StatusFailed {
			continue
		}
		candidates = append(candidates, t)
	}
	e.runMu.Unlock()
	if len(candidates) == 0 {
		return
	}
	var manifest map[string]discovery.RemoteEntry
	var err error
	if e.run.Config.Direction.Effective() == state.DirectionRemoteToLocal {
		manifest, err = collectLocalManifest(e.run.Destination.Path)
	} else {
		var known bool
		manifest, known, err = e.remote.DestManifest(ctx)
		if err == nil && !known {
			err = errors.New("destination metadata unavailable")
		}
	}
	if err != nil {
		e.warnf("resume reconciliation skipped: %v", err)
		return
	}
	if e.run.Config.Verify != state.VerifyNone {
		var present []*state.Task
		for _, t := range candidates {
			entry, ok := manifest[t.Path]
			if ok && entry.Size == t.Size && entry.ModTime.Equal(t.ModTime) {
				present = append(present, t)
			}
		}
		if len(present) == 0 {
			return
		}
		if err := e.transitionTasks(present, func(t *state.Task) {
			t.Status = state.StatusRunning
			t.Error = ""
		}); err != nil {
			e.warnf("resume reconciliation skipped: %v", err)
			return
		}
		e.logf("resume: %d file(s) already present at the destination; verifying them without transferring", len(present))
		return
	}
	reconciled := 0
	for _, t := range candidates {
		if ctx.Err() != nil {
			break
		}
		entry, ok := manifest[t.Path]
		if !ok || entry.Size != t.Size || !entry.ModTime.Equal(t.ModTime) {
			continue
		}
		// Native temp objects and rsync partials are not destination
		// entries, so a matching entry here means the file itself is done.
		tempPath := ""
		if t.Backend == state.BackendMSCP || t.Backend == state.BackendSFTP {
			tempPath = e.nativeTempPath(t)
		}
		e.runMu.Lock()
		prevStatus, prevErr := t.Status, t.Error
		t.Status = state.StatusCompleted
		t.Error = ""
		e.runMu.Unlock()
		if serr := e.saveRun(); serr != nil {
			e.runMu.Lock()
			t.Status, t.Error = prevStatus, prevErr
			e.runMu.Unlock()
			return
		}
		// The published file is live and completion is durable: remove the
		// temp, then retire the checkpoint that names it (kept when the
		// temp could not be removed, so the next resume retries).
		if t.Backend == state.BackendMSCP || t.Backend == state.BackendSFTP {
			if tempPath == "" || e.removePublishedTemp(ctx, nil, t, tempPath, false) {
				if err := e.retireCheckpoint(t); err != nil {
					e.warnf("resume reconciliation: retire checkpoint for %s: %v", t.Path, err)
				}
			}
		}
		reconciled++
	}
	if reconciled > 0 {
		e.logf("resume: %d file(s) already complete at the destination; marked completed without transferring", reconciled)
	}
}

// retireCompletedCheckpoints is the resume-time recovery pass for completed
// tasks that still reference a checkpoint (a crash between completion and
// reference cleanup). The completed status is already durable, so clearing
// the reference and removing the file cannot lose transfer progress.
func (e *Executor) retireCompletedCheckpoints(ctx context.Context) error {
	if ctx == nil {
		return errors.New("executor: nil context while retiring completed checkpoints")
	}
	// A pre-cancelled resume must not mutate cleanup state or start ssh. By
	// leaving the completed task's checkpoint reference intact, a later
	// resume can retry the cleanup with the remote temp path still known.
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("executor: completed-checkpoint cleanup interrupted before starting: %w", err)
	}
	var refs []*state.Task
	e.runMu.Lock()
	for i := range e.run.Tasks {
		t := &e.run.Tasks[i]
		if t.Status == state.StatusCompleted && t.Checkpoint != "" {
			refs = append(refs, t)
		}
	}
	e.runMu.Unlock()
	if len(refs) == 0 {
		return nil
	}
	// Remove each native task's temp first (its path is recorded only in
	// the checkpoint; the final is already published, so this is pure
	// cleanup), then persist the cleared references of the tasks that have
	// nothing left to remove, then delete those checkpoint files. A task
	// whose temp could not be removed keeps its reference, so a later
	// resume retries; an interruption stops the pass and leaves every
	// reference it has not cleared intact.
	var done []*state.Task
	var interrupted error
	for _, t := range refs {
		if t.Backend == state.BackendMSCP || t.Backend == state.BackendSFTP {
			if tp := e.nativeTempPath(t); tp != "" {
				if err := ctx.Err(); err != nil {
					interrupted = err
					break
				}
				if !e.removePublishedTemp(ctx, nil, t, tp, false) {
					continue
				}
			}
		}
		done = append(done, t)
	}
	if len(done) > 0 {
		e.runMu.Lock()
		paths := make([]string, len(done))
		for i, t := range done {
			paths[i] = t.Checkpoint
			t.Checkpoint = ""
		}
		e.runMu.Unlock()
		if err := e.saveRun(); err != nil {
			e.runMu.Lock()
			for i, t := range done {
				t.Checkpoint = paths[i]
			}
			e.runMu.Unlock()
			return fmt.Errorf("executor: clear completed checkpoint references: %w", err)
		}
		for _, cp := range paths {
			if err := os.Remove(cp); err != nil && !errors.Is(err, os.ErrNotExist) {
				e.warnf("remove leftover checkpoint %s: %v", cp, err)
			}
		}
	}
	if interrupted == nil {
		interrupted = ctx.Err()
	}
	if interrupted != nil {
		return fmt.Errorf("executor: completed-checkpoint cleanup interrupted: %w", interrupted)
	}
	return nil
}

// removeRunCheckpointDir removes the run's own checkpoint directory after a
// fully successful run, clearing any harmless leftovers from an earlier
// crash. It acts only on CatSync's per-run state directory.
func (e *Executor) removeRunCheckpointDir() {
	abs, err := filepath.Abs(e.cfg.StateDir)
	if err != nil {
		return
	}
	dir := filepath.Join(abs, "checkpoints", e.run.ID)
	if err := os.RemoveAll(dir); err != nil {
		e.warnf("remove checkpoint directory %s: %v", dir, err)
	}
}

// ensureDestinationRoot makes the directory-source destination root exist and
// be a directory before any transfer write. Single-file runs keep their
// point-to-point destination semantics, and dry runs never touch the
// destination.
func (e *Executor) ensureDestinationRoot(ctx context.Context) error {
	if e.run == nil || e.run.Config.DryRun || e.run.Source.File != "" {
		return nil
	}
	if e.run.Config.Direction.Effective() == state.DirectionRemoteToLocal {
		root := e.run.Destination.Path
		fi, err := os.Lstat(root)
		switch {
		case err == nil:
			if !fi.IsDir() {
				return fmt.Errorf("%w: local destination root %q exists but is not a directory", ErrInvalidConfig, root)
			}
			return nil
		case errors.Is(err, os.ErrNotExist):
			if err := os.MkdirAll(root, 0o755); err != nil {
				return fmt.Errorf("create local destination root %q: %w", root, err)
			}
			fi, err = os.Lstat(root)
			if err != nil || !fi.IsDir() {
				return fmt.Errorf("local destination root %q is not a directory after creation", root)
			}
			return nil
		default:
			return fmt.Errorf("inspect local destination root %q: %w", root, err)
		}
	}
	return e.remote.EnsureDestRoot(ctx)
}
