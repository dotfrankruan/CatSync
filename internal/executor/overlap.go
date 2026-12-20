package executor

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/dotfrankruan/CatSync/internal/backend/multistream"
	"github.com/dotfrankruan/CatSync/internal/discovery"
	"github.com/dotfrankruan/CatSync/internal/process"
	"github.com/dotfrankruan/CatSync/internal/state"
)

// Stage overlap
//
// The transfer stages that write new files — native-small (SFTP),
// parallel-rsync (rsync batches), and native-large (multistream SFTP) — own
// disjoint paths, use their own connections, and never change directory
// attributes (parallel-rsync runs with --no-implied-dirs, the native stages
// only create files), so they may run at the same time. Everything else
// keeps its order:
//
//   - parallel-rsync starts only after native-small has made its routing
//     decision, because native-small hands never-started files to
//     parallel-rsync when the server lacks hardlink@openssh.com.
//   - The conservative rsync stage runs after all three. It receives the
//     large files native-large reroutes, and for uploads it creates and sets
//     the attributes (mode, mtime) of implied parent directories, which
//     could make a directory read-only under a running native write or be
//     undone by one. Running it last keeps today's final directory state.
//   - mirror-reconcile (the only stage that deletes) and verification run
//     strictly after every transfer stage, mirror-reconcile only when no
//     stage failed.
//
// Prompt-safety rule: stages overlap only when nothing they start can ask
// for input. The daemon transport never prompts. For the ssh transport one
// "ssh -o BatchMode=yes host true" probe must succeed first; while stages
// overlap, every ssh CatSync starts (rsync's -e transport, the SFTP session
// pools, and the mkdir/manifest helper calls) also carries BatchMode, so a
// credential that expires mid-run makes a connection fail instead of
// prompting. If the probe fails, the stages run one after another exactly
// as before, and ssh may prompt as before. The probe has a deadline
// (noPromptProbeTimeout): BatchMode does not stop ssh from waiting for a
// security-key touch, so a probe that has not finished in time also
// selects the sequential order. Interactive re-authentication
// (--on-auth-failure retry) never runs while stages overlap: a stage that
// failed authentication is retried after all overlapping stages returned,
// one stage at a time, behind a single prompt. A stage whose SFTP login
// timed out under BatchMode (session 0 of a NoPrompt pool has the same
// deadline as the pools' other BatchMode dials) is likewise run again on
// its own afterwards. Any later stage of the group that received work
// while those ran (native-small rerouting to parallel-rsync) then runs
// again too, and finalize never completes a run with a task still pending
// or running.
//
// Not detected by the probe: an agent key added with "ssh-add -c" asks for
// a confirmation through the agent's askpass for every login (once for the
// probe, then once per overlapping login), and a probe that rode an
// existing ControlMaster connection proves nothing once ControlPersist
// expires; later logins then fail under BatchMode, which is the fail-closed
// behavior and goes through the retries above.
//
// Connection budget: while stages overlap, the rsync processes of
// parallel-rsync and the SFTP sessions of both native pools share one
// budget of min(--jobs × --streams, MaxSSHConnections) connections — the
// number --jobs × --streams has always described as the run's connection
// estimate, and never less than any single stage needs on its own.
// parallel-rsync reserves its batch slots (at most --jobs) before any stage
// starts and returns them as its last batches finish; each native stage
// with work reserves one slot for its pool's first session, so neither
// pool's concurrent background dials can starve the other's routing
// decision. Every other SFTP dial (the pools dial up to DialConcurrency at
// once) waits for a free slot before its process starts and holds it until
// the session is reaped, so the pools ramp up into whatever the rsync
// batches leave and grow as they finish. Each stage keeps its own --jobs
// limit. Short helper calls (mkdir, manifest, and the per-file touch and
// identity checks) are not counted, as before; they carry BatchMode too.
// When native-small may reroute files to parallel-rsync and parallel-rsync
// has no planned work, one slot is still kept for it until native-small's
// routing is decided, so rerouted files start at once instead of waiting
// for native-large's pool to end.
//
// Login limit: the budget counts connections, not logins in progress, and
// sshd drops new connections once too many are unauthenticated at once
// (MaxStartups, 10 by default; the daemon's TCP handshake slots likewise).
// So while stages overlap, one run-wide limit (overlapLoginLimit: 4 over
// ssh, the daemon pool's own bound over the daemon transport) covers every
// login the group starts: both pools' dials (SFTPConfig.Handshake), the
// helper commands, and the rsync batches. An rsync batch's login cannot be
// observed, so it counts from just before rsync starts until its first
// progress output, its exit, or rsyncLoginHold. A batch whose connection
// was dropped before the remote side answered is started again (see
// runRsyncBatch).

// overlapBudget is the run-wide connection budget while stages overlap.
func overlapBudget(jobs, streams int) int {
	return min(MaxSSHConnections, max(jobs, 1)*max(streams, 1))
}

// connBudget is a counting semaphore of transfer connections.
type connBudget struct {
	mu      sync.Mutex
	limit   int
	used    int
	peak    int
	changed chan struct{}
}

func newConnBudget(limit int) *connBudget {
	return &connBudget{limit: limit, changed: make(chan struct{})}
}

// tryAcquire takes up to n free slots without waiting and reports how many
// it took.
func (b *connBudget) tryAcquire(n int) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n = max(0, min(n, b.limit-b.used))
	b.used += n
	b.peak = max(b.peak, b.used)
	return n
}

// acquire waits for one slot.
func (b *connBudget) acquire(ctx context.Context) error {
	b.mu.Lock()
	for b.used >= b.limit {
		ch := b.changed
		b.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
		b.mu.Lock()
	}
	b.used++
	b.peak = max(b.peak, b.used)
	b.mu.Unlock()
	return nil
}

// release returns n slots.
func (b *connBudget) release(n int) {
	if n <= 0 {
		return
	}
	b.mu.Lock()
	b.used -= n
	if b.used < 0 {
		panic("executor: connection budget released more slots than it lent")
	}
	close(b.changed)
	b.changed = make(chan struct{})
	b.mu.Unlock()
}

// admit is the SFTPConfig.Admit hook: one slot per SFTP session.
func (b *connBudget) admit(ctx context.Context) (func(), error) {
	if err := b.acquire(ctx); err != nil {
		return nil, err
	}
	var once sync.Once
	return func() { once.Do(func() { b.release(1) }) }, nil
}

// stats reports the slots in use and the largest number ever in use.
func (b *connBudget) stats() (used, peak int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used, b.peak
}

// overlapRun is the state shared by overlapping stages. It exists only
// while they run; Executor.overlap is nil otherwise.
type overlapRun struct {
	budget *connBudget
	// logins bounds the logins in progress across the whole group (see
	// "Login limit" above).
	logins *loginGate
	// noPrompt: the ssh transport passed the BatchMode probe, so every ssh
	// started while stages overlap carries BatchMode.
	noPrompt bool

	mu            sync.Mutex
	smallReserved int // slots reserved for parallel-rsync, not yet claimed
	// firstReserved holds, per native stage with work, the slot reserved
	// for its pool's first session until that session is admitted or the
	// stage returns. Without it one pool's concurrent background dials
	// could take every free slot before the other pool's first session is
	// admitted, and native-small's routing decision (which parallel-rsync
	// waits for) would wait until native-large had finished.
	firstReserved map[string]bool

	smallRouted     chan struct{} // closed once native-small stops rerouting
	smallRoutedOnce sync.Once
}

// takeSmallReservation hands parallel-rsync the slots reserved for it.
func (ov *overlapRun) takeSmallReservation() int {
	ov.mu.Lock()
	defer ov.mu.Unlock()
	n := ov.smallReserved
	ov.smallReserved = 0
	return n
}

// admitFor returns the SFTPConfig.Admit hook of one native stage's pool:
// its first admission takes the slot reserved for the stage, every other
// one waits for a free slot in the budget. Each returned release gives its
// slot back exactly once.
func (ov *overlapRun) admitFor(stage string) func(context.Context) (func(), error) {
	return func(ctx context.Context) (func(), error) {
		ov.mu.Lock()
		reserved := ov.firstReserved[stage]
		delete(ov.firstReserved, stage)
		ov.mu.Unlock()
		if !reserved {
			return ov.budget.admit(ctx)
		}
		var once sync.Once
		return func() { once.Do(func() { ov.budget.release(1) }) }, nil
	}
}

// releaseFirstReservation returns a native stage's reserved first-session
// slot when its pool never used it (no work, routed elsewhere, an early
// return). It is idempotent.
func (ov *overlapRun) releaseFirstReservation(stage string) {
	ov.mu.Lock()
	reserved := ov.firstReserved[stage]
	delete(ov.firstReserved, stage)
	ov.mu.Unlock()
	if reserved {
		ov.budget.release(1)
	}
}

// transferStage is one stage of the overlap group.
type transferStage struct {
	name    string
	backend state.Backend
	fn      func(context.Context) error
}

// stageResult is one stage's outcome, in canonical stage order.
type stageResult struct {
	name string
	err  error
}

// hook reports a stage boundary to tests.
func (e *Executor) hook(stage, event string) {
	if e.stageHook != nil {
		e.stageHook(stage, event)
	}
}

// overlapNoPrompt reports whether ssh processes started now must carry
// BatchMode because stages overlap.
func (e *Executor) overlapNoPrompt() bool {
	return e.overlap != nil && e.overlap.noPrompt
}

// noPromptArgv inserts "-o BatchMode=yes" after the program of a helper ssh
// argv while stages overlap.
func (e *Executor) noPromptArgv(argv []string) []string {
	if !e.overlapNoPrompt() || len(argv) == 0 {
		return argv
	}
	out := make([]string, 0, len(argv)+2)
	out = append(out, argv[0], "-o", "BatchMode=yes")
	return append(out, argv[1:]...)
}

// smallRoutingSettled tells a waiting parallel-rsync stage that native-small
// will not reroute any more tasks to it. It is idempotent and a no-op when
// stages do not overlap.
func (e *Executor) smallRoutingSettled() {
	if ov := e.overlap; ov != nil {
		ov.smallRoutedOnce.Do(func() { close(ov.smallRouted) })
	}
}

// smallFileSlots returns how many rsync batches parallel-rsync may run at
// once (at most want) and the function that returns slots to the budget.
// Sequential runs keep want and need no budget.
func (e *Executor) smallFileSlots(ctx context.Context, want int) (int, func(int), error) {
	ov := e.overlap
	if ov == nil {
		return want, func(int) {}, nil
	}
	have := ov.takeSmallReservation()
	if have > want {
		ov.budget.release(have - want)
		have = want
	}
	if have > 0 && have < want {
		// A reservation smaller than the batches (for example the one slot
		// kept for files native-small may reroute here): take what else is
		// free now.
		have += ov.budget.tryAcquire(want - have)
	}
	if have == 0 && want > 0 {
		// No reservation (the tasks were rerouted here after planning):
		// wait for one slot and take what else is free.
		if err := ov.budget.acquire(ctx); err != nil {
			return 0, nil, err
		}
		have = 1 + ov.budget.tryAcquire(want-1)
	}
	return have, ov.budget.release, nil
}

// planOverlap decides whether the new-file stages may overlap and sets up
// the shared state. It returns nil (sequential) when fewer than two of them
// have work, when the budget cannot give every stage a connection, or when
// the prompt-safety rule is not met.
func (e *Executor) planOverlap(ctx context.Context) *overlapRun {
	if e.forceSequential {
		return nil
	}
	small := len(e.pendingTasks(state.BackendFPSync))
	sftpSmall := len(e.pendingTasks(state.BackendSFTP))
	large := len(e.pendingTasks(state.BackendMSCP))
	withWork := btoi(small > 0) + btoi(sftpSmall > 0) + btoi(large > 0)
	if withWork < 2 {
		return nil
	}
	jobs, streams := max(e.run.Config.Jobs, 1), max(e.run.Config.Streams, 1)
	limit := overlapBudget(jobs, streams)
	natives := btoi(sftpSmall > 0) + btoi(large > 0)
	reserve := 0
	if small > 0 {
		// Leave at least one slot for each native pool.
		reserve = min(min(small, jobs), limit-natives)
		if reserve < 1 {
			e.logf("stages: a budget of %d connection(s) cannot run %d stages at once; running them one after another", limit, withWork)
			return nil
		}
	} else if e.mayRerouteSmall(sftpSmall) && limit-natives >= 1 {
		// native-small may hand never-started files to parallel-rsync
		// (server without hardlink@openssh.com). Keep one slot for them, so
		// they start as soon as the routing is decided instead of waiting
		// for native-large's pool to give a slot back (which it does only
		// when it ends). The slot returns to the pools if nothing is
		// rerouted.
		reserve = 1
	}
	noPrompt := false
	if e.effectiveTransport() == "ssh" {
		timedOut, err := e.probeNoPrompt(ctx)
		if err != nil {
			switch {
			case ctx.Err() != nil:
			case timedOut:
				e.warnf("stages: ssh did not finish a BatchMode login within %v (most likely a security key waiting for a touch, which BatchMode does not stop; or a very slow host); running transfer stages one after another, where ssh may ask for input", noPromptProbeTimeout)
			default:
				e.logf("stages: ssh may need interactive input (BatchMode probe failed); running transfer stages one after another")
			}
			return nil
		}
		noPrompt = true
	}
	ov := &overlapRun{
		budget:        newConnBudget(limit),
		logins:        newLoginGate(e.overlapLoginLimit()),
		noPrompt:      noPrompt,
		smallRouted:   make(chan struct{}),
		firstReserved: map[string]bool{},
	}
	ov.smallReserved = ov.budget.tryAcquire(reserve)
	// reserve leaves at least one slot per native stage with work.
	for _, st := range []struct {
		name string
		work bool
	}{{"native-small", sftpSmall > 0}, {"native-large", large > 0}} {
		if st.work && ov.budget.tryAcquire(1) == 1 {
			ov.firstReserved[st.name] = true
		}
	}
	return ov
}

// noPromptProbeTimeout bounds the BatchMode probe. Under BatchMode OpenSSH
// still waits, silently, for a FIDO security key that needs a touch, so
// without a bound the run would hang before any transfer with nothing on
// screen. 15 s is three times the pools' fixed BatchMode grace: enough for
// a slow login over a high-latency link, while a BatchMode login that takes
// longer is almost always waiting for something only the user can give. A
// timed-out probe counts as "may prompt": the stages run one after another,
// where ssh's own prompts reach the terminal.
var noPromptProbeTimeout = 15 * time.Second

// probeNoPrompt runs the BatchMode no-op probe within noPromptProbeTimeout
// and reports whether it failed because the deadline passed. Its stderr is
// never shown: a failure only selects the sequential order.
//
// The probe must log in the way the overlapping data streams do, so it
// carries their options (streamSSHOptions): with --ssh-mux auto the
// explicit opt-out -o ControlMaster=no -o ControlPath=none. Through the
// run's private master it would succeed without any login while every
// SFTP session and rsync -e transport, which opt out, authenticates on its
// own. With ssh_config's own ControlPath (effective mode off) the streams
// add nothing and use the user's master, and so does the probe. The master
// itself has already started in the foreground in ensureRemote, before
// planning, so its prompts never compete with overlapping stages.
func (e *Executor) probeNoPrompt(ctx context.Context) (timedOut bool, err error) {
	argv, err := discovery.NoPromptProbeCommandProgPort(e.progs.ssh(), e.destTarget(), e.run.Config.IPv6, e.sshPort(), e.streamSSHOptions()...)
	if err != nil {
		return false, err
	}
	pctx, cancel := context.WithTimeout(ctx, noPromptProbeTimeout)
	defer cancel()
	var stderr strings.Builder
	err = e.withConnection(func() error {
		return process.Run(pctx, process.Spec{Name: argv[0], Args: argv[1:], Env: e.cfg.Env, Stderr: &stderr})
	})
	timedOut = err != nil && ctx.Err() == nil && errors.Is(pctx.Err(), context.DeadlineExceeded)
	return timedOut, err
}

// mayRerouteSmall reports whether native-small may hand files to
// parallel-rsync (routeSmallWithoutHardlink): it has work, the run is an
// upload in auto mode, and rsync is available.
func (e *Executor) mayRerouteSmall(sftpSmall int) bool {
	return sftpSmall > 0 && e.run.Config.Backend == state.BackendAuto &&
		e.run.Config.Direction.Effective() != state.DirectionRemoteToLocal &&
		e.detectTools().Rsync
}

// newFileStages lists the overlap group in canonical order. native-small
// comes first because it may reroute files to parallel-rsync.
func (e *Executor) newFileStages() []transferStage {
	return []transferStage{
		{"native-small", state.BackendSFTP, e.nativeSmallStage},
		{"parallel-rsync", state.BackendFPSync, e.smallFileStage},
		{"native-large", state.BackendMSCP, e.nativeLargeStage},
	}
}

// runNewFileStages runs the overlap group, concurrently when planOverlap
// allows it and one after another otherwise. Results are in canonical order
// whatever the completion order. A sequential run stops at the first stage
// that returns because the context ended, like the historical loop.
func (e *Executor) runNewFileStages(ctx context.Context) []stageResult {
	stages := e.newFileStages()
	if e.stagesHook != nil {
		stages = e.stagesHook(stages)
	}
	ov := e.planOverlap(ctx)
	if ov == nil {
		var out []stageResult
		for _, st := range stages {
			e.progressPhase(st.name)
			e.hook(st.name, "start")
			err := e.runStageWithAuthRetry(ctx, st.name, st.fn)
			e.hook(st.name, "end")
			out = append(out, stageResult{st.name, err})
			if err != nil && ctx.Err() != nil {
				break
			}
		}
		return out
	}

	var active []string
	for _, st := range stages {
		if len(e.pendingTasks(st.backend)) > 0 {
			active = append(active, st.name)
		}
	}
	e.logf("stages: running %s at the same time within %d connection(s)", strings.Join(active, ", "), ov.budget.limit)
	e.progressPhase(strings.Join(active, "+"))

	e.overlap = ov
	results := make([]stageResult, len(stages))
	var wg sync.WaitGroup
	for i, st := range stages {
		results[i].name = st.name
		wg.Add(1)
		go func(i int, st transferStage) {
			defer wg.Done()
			// A first-session slot its pool never used goes back to the
			// others.
			defer ov.releaseFirstReservation(st.name)
			switch st.backend {
			case state.BackendFPSync:
				select {
				case <-ov.smallRouted:
				case <-ctx.Done():
				}
				// Slots it never claimed (no work, or an early return)
				// go back to the native pools.
				defer func() { ov.budget.release(ov.takeSmallReservation()) }()
			case state.BackendSFTP:
				defer e.smallRoutingSettled()
			}
			if err := ctx.Err(); err != nil {
				// Cancelled while waiting: never start the stage.
				results[i].err = err
				return
			}
			e.hook(st.name, "start")
			// No interactive retry while stages overlap; see
			// retryAuthFailedStages.
			results[i].err = st.fn(ctx)
			e.hook(st.name, "end")
		}(i, st)
	}
	wg.Wait()
	e.overlap = nil
	if e.overlapDoneHook != nil {
		e.overlapDoneHook(ov.budget.stats())
	}
	if e.overlapLoginsHook != nil {
		_, peak := ov.logins.stats()
		e.overlapLoginsHook(cap(ov.logins.slots), peak)
	}
	e.finishOverlapGroup(ctx, stages, results)
	return results
}

// finishOverlapGroup runs, after every overlapping stage returned and one
// at a time with the sequential (possibly prompting) connection behavior:
//
//  1. once more, every stage whose SFTP login timed out under BatchMode
//     (most likely a security key waiting for a touch), so the hang
//     degrades to the sequential order instead of failing the stage;
//  2. the interactive re-authentication retries (retryAuthFailedStages);
//  3. every later stage of the group that received work after it had
//     returned (runLateWork).
//
// Then it adds the resume hint to what is left of an authentication
// failure.
func (e *Executor) finishOverlapGroup(ctx context.Context, stages []transferStage, results []stageResult) {
	rerun := len(stages)
	for i := range results {
		if ctx.Err() != nil || !errors.Is(results[i].err, multistream.ErrDialTimeout) {
			continue
		}
		e.warnf("%s stage: an SFTP login did not finish under BatchMode (%v); running the stage again on its own, where ssh may ask for input (for example a security-key touch)", results[i].name, results[i].err)
		e.progressPhase(results[i].name)
		e.hook(results[i].name, "retry")
		results[i].err = stages[i].fn(ctx)
		rerun = min(rerun, i)
	}
	rerun = min(rerun, e.retryAuthFailedStages(ctx, stages, results))
	e.runLateWork(ctx, stages, results, rerun)
	for i := range results {
		results[i].err = withResumeHint(results[i].err)
	}
}

// runLateWork runs, in canonical order, every stage after index from that
// returned without error but has pending tasks again: a stage that ran
// again after the group (a retried native-small that now finds no
// hardlink@openssh.com) can hand never-started files to parallel-rsync
// after parallel-rsync has finished. Passes repeat until no such stage has
// pending tasks or a pass makes no progress. A stage that failed keeps its
// error: the run fails and resume picks up its tasks, as in the sequential
// order. The finalize completion guard backs this up.
func (e *Executor) runLateWork(ctx context.Context, stages []transferStage, results []stageResult, from int) {
	for pass := 0; pass < len(stages) && ctx.Err() == nil; pass++ {
		progressed := false
		for i := from + 1; i < len(stages) && ctx.Err() == nil; i++ {
			if results[i].err != nil {
				continue
			}
			before := e.countPending(stages[i].backend)
			if before == 0 {
				continue
			}
			e.logf("%s stage: %d file(s) were handed to it after it had run; running it again", stages[i].name, before)
			e.progressPhase(stages[i].name)
			e.hook(stages[i].name, "late")
			results[i].err = e.runStageAuthLoop(ctx, stages[i].name, stages[i].fn)
			if e.countPending(stages[i].backend) < before {
				progressed = true
			}
		}
		if !progressed {
			return
		}
	}
}

// countPending counts the pending (not failed) tasks owned by backend b.
func (e *Executor) countPending(b state.Backend) int {
	e.runMu.Lock()
	defer e.runMu.Unlock()
	n := 0
	for i := range e.run.Tasks {
		if t := &e.run.Tasks[i]; t.Backend == b && t.Status == state.StatusPending {
			n++
		}
	}
	return n
}

// retryAuthFailedStages is the overlap counterpart of runStageWithAuthRetry.
// It runs after every overlapping stage returned, so at most one prompt is
// ever shown and no retry runs next to another stage: one prompt covers
// every stage that failed authentication, and those stages are then retried
// one at a time in canonical order with the historical (sequential, possibly
// prompting) connection behavior.
//
// It returns the index of the earliest stage it ran again (len(stages) if
// none).
func (e *Executor) retryAuthFailedStages(ctx context.Context, stages []transferStage, results []stageResult) int {
	first := len(stages)
	if e.cfg.AuthRetry > 0 && e.cfg.Prompt != nil {
		for attempt := 1; attempt <= authRetryLimit && ctx.Err() == nil; attempt++ {
			var failed []int
			for i, r := range results {
				if isAuthFailure(r.err) {
					failed = append(failed, i)
				}
			}
			if len(failed) == 0 {
				break
			}
			for _, i := range failed {
				e.warnf("%s stage: ssh authentication failed: %v", results[i].name, results[i].err)
			}
			ok, perr := e.cfg.Prompt("renew your SSH credentials (for example re-run ssh-add or issue a fresh certificate), then confirm to retry")
			if perr != nil || !ok {
				break
			}
			e.revertAuthFailedTasks()
			for _, i := range failed {
				if ctx.Err() != nil {
					break
				}
				e.logf("%s stage: retrying after re-authentication (attempt %d/%d)", results[i].name, attempt, authRetryLimit)
				e.progressPhase(results[i].name)
				e.hook(results[i].name, "retry")
				results[i].err = stages[i].fn(ctx)
				first = min(first, i)
			}
		}
	}
	return first
}

// withResumeHint adds the resume advice to an authentication failure that
// is left after any retries.
func withResumeHint(err error) error {
	if err != nil && isAuthFailure(err) {
		return fmt.Errorf("%w (re-authenticate, then run 'catsync resume' to continue)", err)
	}
	return err
}

// overlapSSHLogins is the run-wide bound on ssh logins in progress while
// stages overlap. sshd's default "MaxStartups 10:30:100" starts dropping
// new connections at random once 10 are unauthenticated at the same time,
// counted over every client of the server. Four keeps a whole overlapping
// run at what one pool dialed on its own before (DefaultDialConcurrency),
// and leaves six of the ten for other users and other clients.
const overlapSSHLogins = multistream.DefaultDialConcurrency

// overlapLoginLimit is the run-wide login bound for this run's transport:
// overlapSSHLogins over ssh; over the daemon transport, the bound one pool
// used before (daemonDialConcurrency: min(4, MaxPendingHandshake/2) over
// TCP; 4 over QUIC).
//
// Over TCP the limit covers every handshake the overlapping stages start:
// both pools' SFTP dials, the rsync batches' exec channels (rsyncLogin),
// and the control RPCs they make (the per-file SetMtime/SameFile/
// RemoteIdentity hooks through SFTPConfig.Handshake, MkdirParents and the
// source recheck through gateRemoteOp). Control RPCs keep one idle
// keep-alive connection (daemon.RPCConnBudget), so most of those RPCs make
// no handshake at all and the gate overcounts them, which only slows them
// a little. Concurrent handshakes from the group therefore stay at or below
// half of MaxPendingHandshake, and the other half stays free for RPCs made
// outside the gate (the detached heartbeat, verification after the group)
// and other clients.
func (e *Executor) overlapLoginLimit() int {
	if r, ok := e.remote.(daemonRemote); ok && r.client != nil {
		return daemonDialConcurrency(r.client.Limits(), e.daemonTransport())
	}
	return overlapSSHLogins
}

// loginGate is a counting semaphore of logins in progress, shared by both
// native pools, the rsync batches, and the helper commands of overlapping
// stages.
type loginGate struct {
	slots chan struct{}

	mu             sync.Mutex
	inFlight, peak int
}

func newLoginGate(n int) *loginGate {
	return &loginGate{slots: make(chan struct{}, max(n, 1))}
}

// acquire waits for a login slot. The returned done frees it and is safe
// to call more than once.
func (g *loginGate) acquire(ctx context.Context) (func(), error) {
	select {
	case g.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	g.mu.Lock()
	g.inFlight++
	g.peak = max(g.peak, g.inFlight)
	g.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			g.inFlight--
			g.mu.Unlock()
			<-g.slots
		})
	}, nil
}

// stats reports the logins in progress and the largest number ever at once.
func (g *loginGate) stats() (inFlight, peak int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.inFlight, g.peak
}

// gateRemoteOp runs fn, one remoteOps helper call (MkdirParents,
// SourceManifest), under the run-wide login limit while stages overlap.
// Over ssh the helper's ssh process runs through runAux, which takes a
// slot only when it connects directly (a session on the live master is no
// login), so fn runs as is: wrapping it here would count master sessions
// and, with every slot held by such wrappers, deadlock their direct
// fallbacks. Over the daemon transport the helper is a control RPC, gated
// as one login as before.
func (e *Executor) gateRemoteOp(ctx context.Context, fn func() error) error {
	if e.effectiveTransport() == "ssh" {
		return fn()
	}
	return e.gateLogin(ctx, fn)
}

// gateLogin runs fn, a short helper command (one login and one remote
// command), under the run-wide login limit while stages overlap.
func (e *Executor) gateLogin(ctx context.Context, fn func() error) error {
	ov := e.overlap
	if ov == nil || ov.logins == nil {
		return fn()
	}
	done, err := ov.logins.acquire(ctx)
	if err != nil {
		return err
	}
	defer done()
	return fn()
}

// rsyncLoginHold bounds how long an rsync batch counts as logging in. rsync
// starts its own ssh (or, on the daemon transport, CatSync's rsh helper),
// whose login CatSync cannot observe, so a batch holds a login slot from
// just before rsync starts until its first progress output (which needs
// the remote side to be running), its exit, or rsyncLoginHold, whichever
// comes first. 3 s covers a login over a slow link; a longer one is
// counted for 3 s only.
var rsyncLoginHold = 3 * time.Second

// rsyncLogin takes a login slot for one rsync batch and returns the function
// that frees it (idempotent). Overlapping stages and standalone SSH
// parallel-rsync runs both use a bounded gate; the daemon transport is a
// no-op because its rsync uses the local rsh helper. The slot also frees itself
// after rsyncLoginHold.
func (e *Executor) rsyncLogin(ctx context.Context) (func(), error) {
	gate := e.rsyncLoginGate()
	if gate == nil {
		return func() {}, nil
	}
	done, err := gate.acquire(ctx)
	if err != nil {
		return nil, err
	}
	timer := time.AfterFunc(rsyncLoginHold, done)
	return func() {
		timer.Stop()
		done()
	}, nil
}

// rsyncLoginGate returns the run-wide login gate for rsync batches. Overlapping
// stages share ov.logins. A sequential run still has a parallel-rsync stage
// that may launch many batches at once (for example 22 batches from 42k small
// files), so SSH uses the same bounded gate even when no other stage overlaps.
// The daemon transport's rsync batches use the local rsh agent and do not open
// SSH logins, so they need no standalone gate.
func (e *Executor) rsyncLoginGate() *loginGate {
	if ov := e.overlap; ov != nil && ov.logins != nil {
		return ov.logins
	}
	if e.effectiveTransport() != "ssh" {
		return nil
	}
	e.standaloneLoginMu.Lock()
	defer e.standaloneLoginMu.Unlock()
	if e.standaloneLoginGate == nil {
		e.standaloneLoginGate = newLoginGate(overlapSSHLogins)
	}
	return e.standaloneLoginGate
}

// firstWriteWriter calls first once, on the first non-empty write, and
// forwards every write to w (which may be nil).
type firstWriteWriter struct {
	w     interface{ Write([]byte) (int, error) }
	once  sync.Once
	first func()
}

func (f *firstWriteWriter) Write(p []byte) (int, error) {
	if len(p) > 0 {
		f.once.Do(f.first)
	}
	if f.w == nil {
		return len(p), nil
	}
	return f.w.Write(p)
}
