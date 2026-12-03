package multistream

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"sort"
	"sync"
	"time"

	"github.com/pkg/sftp"

	"github.com/dotfrankruan/CatSync/internal/process"
)

// ErrSessionPoolClosed rejects Acquire after Close.
var ErrSessionPoolClosed = errors.New("multistream: sftp session pool is closed")

// SessionEventKind names one session-lifecycle or first-write event.
type SessionEventKind int

const (
	// EventDialStart: the pool starts dialing one session.
	EventDialStart SessionEventKind = iota + 1
	// EventSessionReady: the session's SFTP handshake completed.
	EventSessionReady
	// EventDialFailed: a dial failed. For a background or probe dial the
	// pool continues with the sessions it has.
	EventDialFailed
	// EventSessionLost: an established session ended on its own (the ssh
	// process exited or the data connection closed). It is never handed out
	// again.
	EventSessionLost
	// EventHandleJoinFailed: a file could not open its handle on a session
	// that joined after the file started; the file continues without it.
	// A failure caused by cancellation or Close, which close the sessions,
	// is not reported; a handle that found the temp or source changed
	// always is.
	EventHandleJoinFailed
	// EventFirstWrite: the first bytes of one file transfer were written.
	EventFirstWrite
	// EventFirstChunkWritten: the first chunk of one file transfer was
	// durably written and checkpointed.
	EventFirstChunkWritten
)

func (k SessionEventKind) String() string {
	switch k {
	case EventDialStart:
		return "dial_start"
	case EventSessionReady:
		return "ready"
	case EventDialFailed:
		return "dial_failed"
	case EventSessionLost:
		return "lost"
	case EventHandleJoinFailed:
		return "handle_join_failed"
	case EventFirstWrite:
		return "first_write"
	case EventFirstChunkWritten:
		return "first_chunk_written"
	}
	return fmt.Sprintf("event_%d", int(k))
}

// SessionEvent is one timing/diagnostic event delivered to
// SFTPConfig.OnEvent.
type SessionEvent struct {
	Kind SessionEventKind
	// Session is the pool-wide session index, or -1 when the event is not
	// about one session (first-write events).
	Session int
	// Ramp reports a dial after the pool's first session (and after the
	// probe). Its failure only stops the ramp: the pool keeps working with
	// fewer sessions.
	Ramp bool
	// Background reports a ramp dial that ran while data could already
	// flow.
	Background bool
	// Probe reports the foreground BatchMode dial that decides whether the
	// ssh configuration can authenticate without prompting.
	Probe bool
	// BatchMode reports an ssh dial that ran with -o BatchMode=yes.
	BatchMode bool
	// Elapsed is measured from pool creation (session events) or from the
	// start of the file transfer (first-write events).
	Elapsed time.Duration
	// Err carries the cause of a failure event.
	Err error
}

func (c SFTPConfig) emit(start time.Time, ev SessionEvent) {
	if c.OnEvent == nil {
		return
	}
	ev.Elapsed = time.Since(start)
	c.OnEvent(ev)
}

// rampMode is how a pool grows past its first session.
type rampMode int

const (
	// rampUndecided: no session has been established yet.
	rampUndecided rampMode = iota
	// rampBackground: sessions after the first are dialed in the background
	// while data flows; every ssh dial uses BatchMode, so none can prompt.
	rampBackground
	// rampEager: the historical behavior. Every session is dialed in the
	// foreground, sequentially, before any lease is granted, because the
	// ssh configuration may need interactive input.
	rampEager
)

// poolSession is one established session owned by a SessionPool.
type poolSession struct {
	index  int
	sess   *sftpSession
	cancel context.CancelFunc // ends the process context after teardown
	users  int                // leases currently assigned this session
	dead   bool               // lost or shut down: never handed out again
	lost   bool               // ended on its own; its teardown error is not the pool's
	// release returns the session's SFTPConfig.Admit slot; nil without Admit.
	release func()

	closeOnce sync.Once
	closeErr  error
}

// shutdown tears the session down and reaps its process, exactly once.
func (s *poolSession) shutdown() error {
	s.closeOnce.Do(func() {
		s.closeErr = s.sess.close()
		s.cancel()
		if s.release != nil {
			s.release()
		}
	})
	return s.closeErr
}

// SessionPool is a set of SFTP sessions to one destination that grows to a
// fixed size while it is in use and can be shared by several concurrent file
// transfers (each lease opens its own file handles on the shared clients).
//
// # Ramp-up
//
// One dialer goroutine at a time drives the dials. Every dial that may
// prompt runs alone: the first session, the BatchMode probe, and every dial
// of the eager ramp are dialed strictly one after another, so the pool's
// own dials can never have two prompts pending. Only background ramp dials,
// which cannot prompt, run concurrently (see Concurrent dials below). The
// first session is dialed exactly as before (it may prompt).
// It alone answers AcquireFirst, which routing decisions (the hardlink
// capability probe) use, so a stage that is routed elsewhere never dials a
// second session. The rest of the pool is dialed only once Warm or Acquire
// asks for it, and how depends on whether the configuration can prompt:
//
//   - The daemon transport (SFTPConfig.Dial) never prompts. Leases are
//     granted as soon as the first session is up, and the remaining sessions
//     join in the background.
//   - For system ssh, the second session is a foreground probe dialed with
//     "-o BatchMode=yes". If it succeeds, the configuration authenticates
//     without any input (agent, unencrypted key, certificate, ...), leases
//     are granted, and every later dial also uses BatchMode, so a background
//     dial fails instead of prompting. If the probe fails for any reason, the
//     pool falls back to the historical eager behavior: the remaining
//     sessions are dialed in the foreground without BatchMode (prompting in
//     turn, as before) and leases are granted only after that batch. Callers
//     run Warm before per-file progress output starts, so those prompts come
//     first.
//   - A BatchMode dial (the probe or a background dial) that has not
//     finished within nonInteractiveDialGrace plus twice the first session's
//     dial time is aborted and counts as failed. Under BatchMode OpenSSH
//     still waits for a security-key touch, without printing anything, so
//     this bounds that wait: a timed-out probe selects the eager ramp, and a
//     timed-out background dial stops the ramp.
//   - With SFTPConfig.NoPrompt the caller has already proven that ssh needs
//     no input: there is no probe, every dial (session 0, fresh attempts,
//     and the ramp) uses BatchMode, and the pool is in background mode from
//     construction, so it can never select the eager ramp and Warm never
//     dials a session that may prompt.
//
// Background dials never print ssh's stderr; their failures are reported
// through SFTPConfig.OnEvent with the captured stderr in the error.
//
// # Concurrent dials
//
// In background mode up to SFTPConfig.DialConcurrency ramp dials (default
// DefaultDialConcurrency) are in flight at once, each on its own goroutine
// with its own BatchMode deadline and its own events. A dial is reserved
// (index, slot, size budget) under the pool lock and settled under it: its
// slot is freed in the same critical section in which its session joins,
// so the ramp can never start a dial that would take the pool over size.
//
// # Admission
//
// With SFTPConfig.Admit, every dial (session 0, the probe, eager and
// background ramp dials, replacements) first waits for a slot in a
// caller-wide connection budget, after its pool reservation and before its
// process starts (see runDial). The slot belongs to the session from then
// on and is returned exactly once: when a failed or aborted dial has been
// reaped, or when the session is shut down (lost, Close, or a dial that
// completed during Close). A dial waiting for admission is counted against
// the pool size and DialConcurrency like a dial in flight, is not timed by
// the BatchMode deadline, emits no events, and is aborted by Close and
// cancellation; a ramp dial waiting for a slot does not hold up files that
// already run on the sessions the pool has.
//
// # Distribution
//
// File leases (Acquire) get sessions, not slots: each concurrently active
// file aims for an even share of the pool (water-filled over the active
// leases plus the leases ExpectLeases says are still coming, never more than
// its want), and a file holds a session exclusively whenever possible:
//
//   - A new lease takes idle sessions up to its share. With no idle session
//     and the pool still ramping in the background, it waits for the next
//     session instead of sharing a busy one. A lease that has a session
//     leaves one idle session for each lease ExpectLeases still expects at
//     once, so the next file of a wave starts without waiting for the ramp.
//   - Every session that becomes idle — dialed late, released by a finished
//     file, or a replacement — goes to the active lease furthest below its
//     share, which picks it up mid-copy (Lease.Follow, AddClient).
//   - Only a lease that has no session at all, while no idle session exists
//     and the pool cannot grow, shares one: the least-used live session.
//     That happens only when the active leases ask for more sessions than
//     are live, and it keeps the number of files a lost session fails as
//     small as the pool allows.
//
// A lease never gives a session back before Release, so a share is reached
// by adding sessions, never by taking them from a running file.
//
// # Failure semantics
//
//   - The first session of an attempt failing fails every Acquire waiting
//     on that attempt, exactly like a failed WithClients. The next Acquire
//     starts a new attempt. In eager mode a new attempt redials only that
//     first session, so it prompts at most once.
//   - Any later dial failing (background or eager) stops the ramp: the pool
//     keeps the sessions it has, reports EventDialFailed, and never retries
//     ramp dials, so a server-side session limit cannot cause a dial storm.
//     Concurrent dials already in flight are not aborted; each finishes
//     under its own deadline, and one that succeeds joins the pool.
//   - A session that ends on its own is reaped, reported as
//     EventSessionLost, and never handed out again. Every file holding a
//     handle on it sees I/O errors and fails (normally one file, because
//     sessions are exclusive; more only when the pool had to share); no
//     chunk on it can be checkpointed, because the durability barrier
//     (fsync) fails too. In background mode the pool dials a replacement
//     unless the ramp was stopped.
//
// The pool never holds more than size sessions, counting dials in flight
// and lost sessions still being reaped. Every process (including those
// still dialing) is reaped by Close or by cancellation of the context
// passed to NewSessionPool, and a dial that completes during Close is shut
// down instead of joining.
type SessionPool struct {
	cfg   SFTPConfig
	argv  []string // ssh argv; nil for the Dial transport
	size  int
	ctx   context.Context
	stop  context.CancelFunc
	start time.Time

	mu       sync.Mutex
	changed  chan struct{} // closed and replaced on every state change
	sessions []*poolSession
	live     []*poolSession
	leases   map[*Lease]struct{}
	next     int
	mode     rampMode
	dialing  bool // the dialer goroutine is running
	// inFlight counts dials in progress; dialCancels aborts them (by
	// session index). reaping counts lost sessions whose process is still
	// being torn down. Sessions are counted against size from the moment
	// their dial is reserved until they are reaped: live + inFlight +
	// reaping never exceeds size.
	inFlight int
	// admitting counts the dials in inFlight that are still waiting for
	// SFTPConfig.Admit: they hold a pool reservation but no connection.
	admitting   int
	dialCancels map[int]context.CancelFunc
	reaping     int
	// dialLimit bounds concurrent background ramp dials (DialConcurrency).
	dialLimit int
	gen       int
	failedGen int
	failErr   error
	ready     bool
	rampDone  bool // a later dial failed: no more ramp dials
	closed    bool
	stats     PoolStats

	// wantRamp is set by the first Warm or Acquire: the dialer may go past
	// the first session (probe, then ramp). Until then the pool holds at
	// most one session, enough for AcquireFirst.
	wantRamp bool
	// eagerDone records that the eager (prompting) ramp ran once; a later
	// fresh attempt redials only its first session.
	eagerDone bool
	// firstDial is how long the pool's first successful dial took; it
	// scales the BatchMode dial deadline.
	firstDial time.Duration
	// seq orders leases by creation; acquired counts file leases created.
	seq, acquired int
	// planTotal and planConcurrent come from ExpectLeases.
	planTotal, planConcurrent int

	dialWG  sync.WaitGroup
	watchWG sync.WaitGroup
}

// PoolStats summarizes a pool's lifetime, for tests and diagnostics.
type PoolStats struct {
	// Started counts dial attempts (successful or not); with
	// SFTPConfig.Admit, only dials that were admitted (or whose admission
	// failed while the pool was open).
	Started int
	// Established counts sessions whose handshake succeeded.
	Established int
	// Failed counts failed dials, Lost sessions that ended on their own.
	Failed, Lost int
	// Live is the number of sessions currently usable, Peak the largest
	// number of sessions ever held at once (including dials in flight and
	// lost sessions still being reaped, but not dials still waiting for
	// SFTPConfig.Admit, which have no process).
	Live, Peak int
}

// NewSessionPool creates a pool of up to size sessions. No session is
// dialed until the first Acquire. ctx bounds the lifetime of every session
// process: cancelling it tears the pool down; Close must still be called.
func NewSessionPool(ctx context.Context, cfg SFTPConfig, size int) (*SessionPool, error) {
	if ctx == nil {
		return nil, errors.New("multistream: nil context")
	}
	if size < 1 || size > MaxSFTPStreams {
		return nil, fmt.Errorf("multistream: streams must be between 1 and %d, got %d", MaxSFTPStreams, size)
	}
	var argv []string
	if cfg.Dial == nil {
		var err error
		if argv, err = cfg.Command(); err != nil {
			return nil, err
		}
	}
	limit := cfg.DialConcurrency
	if limit <= 0 {
		limit = DefaultDialConcurrency
	}
	pctx, stop := context.WithCancel(ctx)
	p := &SessionPool{
		cfg: cfg, argv: argv, size: size, ctx: pctx, stop: stop,
		start: time.Now(), changed: make(chan struct{}),
		leases: map[*Lease]struct{}{}, failedGen: -1,
		dialCancels: map[int]context.CancelFunc{}, dialLimit: min(limit, size),
	}
	if cfg.NoPrompt {
		// The caller proved that no dial can need input: skip the probe,
		// dial even the first session with BatchMode, and ramp behind it.
		p.mode = rampBackground
	}
	// Cancellation watcher: close every read end so in-flight SFTP calls on
	// a Dial transport (whose connection is not bound to the context)
	// unblock, exactly like the WithClients watcher.
	p.watchWG.Add(1)
	go func() {
		defer p.watchWG.Done()
		<-pctx.Done()
		p.mu.Lock()
		all := append([]*poolSession(nil), p.sessions...)
		p.mu.Unlock()
		for _, s := range all {
			s.sess.closeRx()
		}
	}()
	return p, nil
}

// Size is the maximum number of sessions the pool holds.
func (p *SessionPool) Size() int { return p.size }

// Stats returns a snapshot of the pool's counters.
func (p *SessionPool) Stats() PoolStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	st := p.stats
	st.Live = len(p.live)
	return st
}

// broadcastLocked wakes every waiter.
func (p *SessionPool) broadcastLocked() {
	close(p.changed)
	p.changed = make(chan struct{})
}

// heldLocked is the number of sessions counted against the pool size:
// live ones, dials in flight, and lost ones still being reaped.
func (p *SessionPool) heldLocked() int {
	return len(p.live) + p.inFlight + p.reaping
}

// notePeakLocked records the connection peak: held sessions, except dials
// still waiting for admission, which have no process yet.
func (p *SessionPool) notePeakLocked() {
	if n := p.heldLocked() - p.admitting; n > p.stats.Peak {
		p.stats.Peak = n
	}
}

// acquireKind selects what acquire waits for and returns.
type acquireKind int

const (
	// acquireFile: a file lease (Acquire), after the pool is ready.
	acquireFile acquireKind = iota
	// acquireFirst: a one-session lease (AcquireFirst) on the first session.
	acquireFirst
	// acquireWarm: no lease (Warm); only wait until the pool is ready.
	acquireWarm
)

// Acquire returns a lease for one file transfer on up to want sessions
// (clamped to 1..size). It starts the ramp if Warm has not, and waits until
// the pool is ready: the first session is up and, for ssh, the
// interactive-auth decision is made and acted on (in eager mode, every
// session is dialed; see SessionPool). It never waits for a background ramp
// to finish, but a lease that would otherwise have to share a busy session
// waits for the next one the ramp brings up. Sessions assigned after Acquire
// returns are delivered through Follow.
func (p *SessionPool) Acquire(ctx context.Context, want int) (*Lease, error) {
	return p.acquire(ctx, want, acquireFile)
}

// AcquireFirst returns a one-session lease for a short operation that only
// needs a working session, such as a capability probe or a cleanup. It
// needs only the pool's first session: it never starts the probe or the
// ramp, so routing a stage costs one dial (and at most one prompt). Its
// session may be one that file leases use as well.
func (p *SessionPool) AcquireFirst(ctx context.Context) (*Lease, error) {
	return p.acquire(ctx, 1, acquireFirst)
}

// Warm starts the ramp and waits until file leases can be granted: after
// the BatchMode probe in background mode, after every session is dialed in
// eager mode (where ssh may prompt for each). Callers run it after routing
// and before per-file progress output, so no prompt appears once files
// copy. A failure of the pool's first session is returned like Acquire's.
func (p *SessionPool) Warm(ctx context.Context) error {
	_, err := p.acquire(ctx, 1, acquireWarm)
	return err
}

// ExpectLeases tells the pool that about total file leases will be
// acquired over its life, at most concurrent of them at once (for a stage:
// its file count and --jobs). Until they have all been acquired, shares are
// computed as if the missing leases were already active, so the first files
// cannot take the sessions that the next files would need, and a file that
// finishes leaves its sessions to the next file instead of to running ones.
// Without it, shares are computed over the active leases only.
func (p *SessionPool) ExpectLeases(total, concurrent int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.planTotal, p.planConcurrent = max(total, 0), max(concurrent, 0)
	p.rebalanceLocked()
}

func (p *SessionPool) acquire(ctx context.Context, want int, kind acquireKind) (*Lease, error) {
	if ctx == nil {
		return nil, errors.New("multistream: nil context")
	}
	want = max(1, min(want, p.size))
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("multistream: sftp sessions cancelled before starting: %w", err)
	}
	p.mu.Lock()
	if kind != acquireFirst {
		p.wantRamp = true
	}
	myGen := -1
	// pending is this caller's file lease while it waits for its first
	// session; it is registered so the pool can hand it one.
	var pending *Lease
	drop := func() {
		if pending != nil {
			p.dropLeaseLocked(pending)
			pending = nil
		}
	}
	for {
		if p.closed {
			drop()
			p.mu.Unlock()
			return nil, ErrSessionPoolClosed
		}
		if err := p.ctx.Err(); err != nil {
			drop()
			p.mu.Unlock()
			return nil, fmt.Errorf("multistream: sftp sessions interrupted: %w", err)
		}
		usable := len(p.live) > 0 && (kind == acquireFirst || p.ready)
		if usable {
			switch kind {
			case acquireWarm:
				p.mu.Unlock()
				return nil, nil
			case acquireFirst:
				l := p.newFirstLeaseLocked()
				p.mu.Unlock()
				return l, nil
			}
			if pending == nil {
				pending = p.newLeaseLocked(want)
			}
			if len(pending.assigned) > 0 {
				l := pending
				p.mu.Unlock()
				return l, nil
			}
		} else {
			drop()
		}
		// An attempt this caller waited for (or a later one) failed.
		if myGen >= 0 && p.failedGen >= myGen {
			drop()
			err := p.failErr
			p.mu.Unlock()
			return nil, err
		}
		if !p.dialing {
			if len(p.live) == 0 {
				p.startDialerLocked(true)
				myGen = p.gen
			} else if !usable {
				// The first session is up; go on to the probe and ramp.
				p.startDialerLocked(false)
			}
		} else if myGen < 0 {
			myGen = p.gen
		}
		ch := p.changed
		p.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			p.mu.Lock()
			drop()
			p.mu.Unlock()
			return nil, fmt.Errorf("multistream: sftp sessions interrupted: %w", ctx.Err())
		case <-p.ctx.Done():
		}
		p.mu.Lock()
	}
}

// startDialerLocked starts the single dialer goroutine. fresh means a new
// attempt whose first session has session-0 semantics.
func (p *SessionPool) startDialerLocked(fresh bool) {
	if fresh {
		p.gen++
		p.ready = false
	}
	p.dialing = true
	p.dialWG.Add(1)
	go p.dialer(p.gen, fresh)
}

// dialKind describes one dial for its events, argv, and deadline.
type dialKind struct {
	batch      bool // ssh runs with -o BatchMode=yes
	ramp       bool // a dial after the first session and the probe
	background bool // data may already be flowing
	probe      bool // the BatchMode probe
}

// event returns the dial's SessionEvent template for session idx; ssh
// reports whether the pool dials system ssh (BatchMode applies).
func (k dialKind) event(idx int, ssh bool) SessionEvent {
	return SessionEvent{Session: idx, Ramp: k.ramp, Background: k.background, Probe: k.probe, BatchMode: k.batch && ssh}
}

// dialSlot is one reserved dial: its session index and the process
// context, a child of the pool context that is cancelled only after the
// session is torn down (or by Close, cancellation, or the BatchMode
// deadline, to abort the dial).
type dialSlot struct {
	idx    int
	ctx    context.Context
	cancel context.CancelFunc
}

// reserveDialLocked claims the next session index and counts the dial
// against the pool size and the in-flight count until settle. It returns
// nil once the pool is closing.
func (p *SessionPool) reserveDialLocked() *dialSlot {
	if p.closed || p.ctx.Err() != nil {
		return nil
	}
	idx := p.next
	p.next++
	dctx, cancel := context.WithCancel(p.ctx)
	p.dialCancels[idx] = cancel
	p.inFlight++
	if p.cfg.Admit != nil {
		// Started and Peak count the dial once it is admitted.
		p.admitting++
	} else {
		p.stats.Started++
		p.notePeakLocked()
	}
	return &dialSlot{idx: idx, ctx: dctx, cancel: cancel}
}

// dialSequential reserves, runs, and settles one dial on the calling
// goroutine: the first session and the probe, which never overlap another
// dial. It returns the session only if it joined the pool.
func (p *SessionPool) dialSequential(k dialKind) (*poolSession, error) {
	p.mu.Lock()
	slot := p.reserveDialLocked()
	p.mu.Unlock()
	if slot == nil {
		return nil, ErrSessionPoolClosed
	}
	s, err := p.runDial(slot, k)
	if !p.settle(slot, s, false) && err == nil {
		return nil, ErrSessionPoolClosed
	}
	return s, err
}

// runDial establishes the session of a reserved slot. It does not touch the
// pool's session accounting; the caller must settle the slot.
func (p *SessionPool) runDial(slot *dialSlot, k dialKind) (*poolSession, error) {
	// Admission into the caller-wide connection budget: after the slot is
	// reserved, so the pool's own bounds already hold while it waits, and
	// before the event and the BatchMode deadline, so waiting for admission
	// is neither timed nor reported as dialing. Close and cancellation reach
	// it through slot.ctx.
	release, err := p.admit(slot, k)
	if err != nil {
		slot.cancel()
		return nil, err
	}
	// The caller-wide handshake limit: like admission, waiting for it is
	// neither timed by the BatchMode deadline nor reported as dialing.
	handshakeDone, err := p.waitHandshake(slot)
	if err != nil {
		release()
		slot.cancel()
		return nil, err
	}
	s, err := p.runAdmitted(slot, k)
	handshakeDone()
	if err != nil {
		// The failed dial's process has been reaped (startSessionQuiet
		// waits for it, and a timed-out session is closed): its slot is
		// free again.
		release()
		return nil, err
	}
	// From here the slot belongs to the session; shutdown returns it.
	s.release = release
	return s, nil
}

// admit waits for SFTPConfig.Admit, when set, on behalf of one reserved
// dial. It returns a release that is safe to call exactly once (a no-op
// without Admit). A wait that ends because the pool is closing reports
// ErrSessionPoolClosed and no event; any other admission failure counts as
// a failed dial.
func (p *SessionPool) admit(slot *dialSlot, k dialKind) (func(), error) {
	if p.cfg.Admit == nil {
		return func() {}, nil
	}
	release, err := p.cfg.Admit(slot.ctx)
	p.mu.Lock()
	p.admitting--
	if err == nil {
		if release == nil {
			release = func() {}
		}
		if slot.ctx.Err() == nil {
			p.stats.Started++
			p.notePeakLocked()
			p.mu.Unlock()
			return release, nil
		}
		// Admitted just as Close or cancellation aborted the dial: hand
		// the slot straight back.
		p.mu.Unlock()
		release()
		p.mu.Lock()
		err = slot.ctx.Err()
	}
	stopping := p.closed || p.ctx.Err() != nil
	if !stopping {
		p.stats.Started++
		p.stats.Failed++
	}
	p.mu.Unlock()
	if stopping {
		return nil, fmt.Errorf("multistream: sftp session %d: %w", slot.idx, ErrSessionPoolClosed)
	}
	err = fmt.Errorf("multistream: sftp session %d: connection budget: %w", slot.idx, err)
	ev := k.event(slot.idx, p.argv != nil)
	ev.Kind, ev.Err = EventDialFailed, err
	p.cfg.emit(p.start, ev)
	return nil, err
}

// waitHandshake waits for SFTPConfig.Handshake, when set, on behalf of one
// admitted dial and returns the function that ends the handshake (a no-op
// without the hook). A wait can only end early because Close or
// cancellation aborted the dial, which is not a dial failure.
func (p *SessionPool) waitHandshake(slot *dialSlot) (func(), error) {
	if p.cfg.Handshake == nil {
		return func() {}, nil
	}
	done, err := p.cfg.Handshake(slot.ctx)
	if err != nil {
		return nil, fmt.Errorf("multistream: sftp session %d: %w: %w", slot.idx, ErrSessionPoolClosed, err)
	}
	if done == nil {
		done = func() {}
	}
	return done, nil
}

// runAdmitted dials the session of an admitted slot.
func (p *SessionPool) runAdmitted(slot *dialSlot, k dialKind) (*poolSession, error) {
	ev := k.event(slot.idx, p.argv != nil)
	ev.Kind = EventDialStart
	p.cfg.emit(p.start, ev)
	argv := p.argv
	if k.batch && argv != nil {
		argv = batchModeArgv(argv)
	}
	began := time.Now()
	deadline := p.armBatchDeadline(k.batch, k.ramp, k.probe, slot.cancel)
	// A BatchMode dial cannot prompt, so its stderr is never needed on the
	// terminal; a failure carries it in the error instead.
	s, err := p.cfg.startSessionQuiet(slot.ctx, argv, k.batch || k.background || k.probe)
	if deadline.expired() {
		if err == nil {
			_ = s.close()
		}
		err = fmt.Errorf("%w after %v: ssh did not finish a BatchMode login (a security key may be waiting for a touch)", ErrDialTimeout, deadline.d)
	}

	p.mu.Lock()
	stopping := p.closed || p.ctx.Err() != nil
	if err != nil {
		p.stats.Failed++
	} else if p.firstDial == 0 {
		p.firstDial = max(time.Since(began), time.Nanosecond)
	}
	p.mu.Unlock()
	if err != nil {
		slot.cancel()
		err = fmt.Errorf("multistream: sftp session %d: %w", slot.idx, err)
		if !stopping {
			// A dial aborted by Close or cancellation is not a failure.
			ev.Kind, ev.Err = EventDialFailed, err
			p.cfg.emit(p.start, ev)
		}
		return nil, err
	}
	ev.Kind = EventSessionReady
	p.cfg.emit(p.start, ev)
	return &poolSession{index: slot.idx, sess: s, cancel: slot.cancel}, nil
}

// settle ends a slot's reservation. An established session s joins the
// pool in the same critical section, so between the end of its dial and
// its registration no other dial can take its place in the size budget.
// stopRamp marks a failed ramp dial: no further ramp dial starts. settle
// reports whether s joined; a session that cannot join (the pool closed
// meanwhile) is shut down and reaped here, so no dial result is ever handed
// out after Close.
func (p *SessionPool) settle(slot *dialSlot, s *poolSession, stopRamp bool) bool {
	p.mu.Lock()
	delete(p.dialCancels, slot.idx)
	p.inFlight--
	if stopRamp && !p.closed && p.ctx.Err() == nil {
		p.rampDone = true
	}
	ok := s != nil && p.addLocked(s)
	if !ok {
		// Wake the ramp loop waiting for a free dial slot.
		p.broadcastLocked()
	}
	p.mu.Unlock()
	if s != nil && !ok {
		_ = s.shutdown()
	}
	return ok
}

// addLocked registers an established session, hands it to leases that want
// more sessions, and starts its liveness watcher. It reports false when the
// pool closed meanwhile; the caller then shuts the session down.
func (p *SessionPool) addLocked(s *poolSession) bool {
	if p.closed || p.ctx.Err() != nil {
		return false
	}
	p.stats.Established++
	p.sessions = append(p.sessions, s)
	p.live = append(p.live, s)
	p.notePeakLocked()
	p.watchWG.Add(1)
	go p.watch(s)
	p.rebalanceLocked()
	p.broadcastLocked()
	return true
}

// ErrDialTimeout marks a BatchMode dial aborted by its deadline. Callers
// can test for it with errors.Is: under BatchMode the usual cause is a
// security key waiting for a touch.
var ErrDialTimeout = errors.New("multistream: sftp session dial timed out")

// nonInteractiveDialGrace is the fixed part of the BatchMode dial deadline
// (see SessionPool); the variable part is twice the first session's dial
// time, so a slow link or server gets proportionally more time.
var nonInteractiveDialGrace = 5 * time.Second

// firstBatchDialGrace is the BatchMode deadline of a dial that has no
// earlier dial of its pool to scale from: session 0 of a NoPrompt pool. It
// is three times nonInteractiveDialGrace, the same allowance the caller's
// own BatchMode probe gets, so a slow first login is not mistaken for a
// touch wait.
var firstBatchDialGrace = 15 * time.Second

// dialDeadline aborts one BatchMode dial that takes too long.
type dialDeadline struct {
	d     time.Duration
	timer *time.Timer
	mu    sync.Mutex
	done  bool
	fired bool
}

// armBatchDeadline starts the deadline of a BatchMode dial over ssh: the
// probe, a ramp dial, and every dial of a NoPrompt pool (including its
// session 0 and fresh attempts, which nothing else bounds: under BatchMode
// a security key waits for a touch without printing anything). Dials that
// may prompt (the first session of other pools, the eager ramp) and the
// daemon transport get none. On expiry it calls cancel, which aborts and
// reaps the dial.
func (p *SessionPool) armBatchDeadline(batch, ramp, probe bool, cancel context.CancelFunc) *dialDeadline {
	dl := &dialDeadline{}
	if !batch || p.argv == nil || (!ramp && !probe && !p.cfg.NoPrompt) {
		return dl
	}
	p.mu.Lock()
	if p.firstDial == 0 {
		// Nothing to scale from yet (session 0 of a NoPrompt pool).
		dl.d = firstBatchDialGrace
	} else {
		dl.d = nonInteractiveDialGrace + 2*p.firstDial
	}
	p.mu.Unlock()
	dl.timer = time.AfterFunc(dl.d, func() {
		dl.mu.Lock()
		defer dl.mu.Unlock()
		if dl.done {
			return
		}
		dl.fired = true
		cancel()
	})
	return dl
}

// expired stops the deadline and reports whether it aborted the dial.
func (dl *dialDeadline) expired() bool {
	if dl.timer == nil {
		return false
	}
	dl.mu.Lock()
	dl.done = true
	fired := dl.fired
	dl.mu.Unlock()
	dl.timer.Stop()
	return fired
}

// dialer is the only goroutine that dials. It runs one attempt (fresh) or
// one continuation, then exits. Until Warm or Acquire sets wantRamp it
// stops after the first session; a later continuation runs the probe and
// the ramp.
func (p *SessionPool) dialer(gen int, fresh bool) {
	defer p.dialWG.Done()
	finish := func(err error) {
		p.mu.Lock()
		p.dialing = false
		switch {
		case len(p.live) > 0:
			if p.wantRamp && p.mode != rampUndecided {
				p.ready = true
			}
		case fresh:
			if err == nil {
				err = errors.New("multistream: sftp sessions ended during setup")
			}
			p.failedGen, p.failErr = gen, err
		}
		// A session lost while this dialer was finishing found it still
		// running and so started no replacement; continue the ramp.
		if len(p.live) > 0 && p.mode == rampBackground && p.wantRamp && !p.rampDone &&
			!p.closed && p.ctx.Err() == nil && p.heldLocked() < p.size {
			p.startDialerLocked(false)
		}
		// Leases waiting for a session the ramp will no longer bring
		// share one now.
		p.rebalanceLocked()
		p.broadcastLocked()
		p.mu.Unlock()
	}

	p.mu.Lock()
	mode := p.mode
	p.mu.Unlock()

	if fresh {
		// Session-0 semantics. Once the pool has proven it can dial without
		// prompting, even a fresh attempt uses BatchMode, because other
		// files' progress may be on screen.
		if _, err := p.dialSequential(dialKind{batch: mode == rampBackground}); err != nil {
			finish(err)
			return
		}
	}

	// Routing (AcquireFirst) needs only the first session; the probe and
	// the ramp wait until a caller asks for the rest of the pool.
	p.mu.Lock()
	wantRamp := p.wantRamp
	p.mu.Unlock()
	if !wantRamp {
		finish(nil)
		return
	}
	if mode == rampUndecided {
		mode = p.decideMode()
	}

	switch mode {
	case rampBackground:
		// Leases may start now; the rest of the ramp runs behind them.
		p.mu.Lock()
		if len(p.live) > 0 {
			p.ready = true
			p.rebalanceLocked()
			p.broadcastLocked()
		}
		p.mu.Unlock()
		p.ramp(mode)
	case rampEager:
		// The prompting ramp runs once per pool, before the first file
		// lease; a later fresh attempt keeps to its first session.
		p.mu.Lock()
		again := p.eagerDone
		p.eagerDone = true
		p.mu.Unlock()
		if !again {
			p.ramp(mode)
		}
	}
	finish(nil)
}

// decideMode runs once, right after the pool's first session: it chooses
// background ramp-up only when no later dial can prompt.
func (p *SessionPool) decideMode() rampMode {
	mode := rampEager
	switch {
	case p.cfg.NoPrompt:
		// Not reached: NewSessionPool already selected background mode.
		// Kept so that no code path can make a NoPrompt pool eager.
		mode = rampBackground
	case p.argv == nil:
		// The daemon transport never prompts.
		mode = rampBackground
	case p.size == 1:
		// Nothing to ramp. Staying eager keeps a later fresh attempt free
		// of BatchMode, because nothing proved that ssh needs no input.
	default:
		_, err := p.dialSequential(dialKind{batch: true, probe: true})
		switch {
		case err == nil:
			mode = rampBackground
		case errors.Is(err, ErrSessionPoolClosed):
			// The pool closed around the probe: nothing else is dialed,
			// so the mode is not recorded.
			return mode
		}
	}
	p.mu.Lock()
	p.mode = mode
	p.mu.Unlock()
	return mode
}

// ramp dials sessions until the pool is full, it is closed, or a dial
// fails. In background mode (no dial can prompt) up to dialLimit dials run
// at the same time, each on its own goroutine with its own BatchMode
// deadline; in eager mode (dials may prompt) exactly one runs at a time.
//
// A failed dial stops the ramp: no new dial starts. Dials already in
// flight are not aborted: each finishes under its own deadline and, if it
// succeeds, joins the pool like any other session. They started before the
// failure was known, aborting them would not undo the server-side
// connection attempt, and keeping them matches the sequential rule that
// the pool keeps the sessions it has. Close and cancellation abort every
// dial in flight; ramp returns only after all of them have settled.
func (p *SessionPool) ramp(mode rampMode) {
	k := dialKind{ramp: true}
	limit := 1
	if mode == rampBackground {
		k.batch, k.background = true, true
		limit = p.dialLimit
	}
	var wg sync.WaitGroup
	defer wg.Wait()
	p.mu.Lock()
	defer p.mu.Unlock()
	for {
		stop := p.closed || p.rampDone || p.ctx.Err() != nil
		for !stop && p.inFlight < limit && p.heldLocked() < p.size {
			slot := p.reserveDialLocked()
			if slot == nil {
				break
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				s, err := p.runDial(slot, k)
				p.settle(slot, s, err != nil)
			}()
		}
		if stop || p.inFlight == 0 {
			// Stopped (in-flight dials settle before wg.Wait returns),
			// or full with nothing in flight.
			return
		}
		ch := p.changed
		p.mu.Unlock()
		<-ch
		p.mu.Lock()
	}
}

// watch reaps a session that ends on its own and keeps the pool from
// handing it out again.
func (p *SessionPool) watch(s *poolSession) {
	defer p.watchWG.Done()
	_ = s.sess.client.Wait()
	p.mu.Lock()
	if p.closed || s.dead {
		p.mu.Unlock()
		return
	}
	s.dead = true
	s.lost = true
	p.removeLiveLocked(s)
	// Still counted against the size until reaped, so a replacement (from
	// this goroutine or from a ramp that is running) is never dialed while
	// the old process is alive.
	p.reaping++
	cancelled := p.ctx.Err() != nil
	p.mu.Unlock()

	_ = s.shutdown()
	if cancelled {
		// Cancellation tore the session down; that is not a loss to report.
		p.mu.Lock()
		p.reaping--
		if len(p.live) == 0 {
			p.ready = false
		}
		p.broadcastLocked()
		p.mu.Unlock()
		return
	}
	var cause error = errors.New("session ended")
	if s.sess.diag != nil {
		if text := s.sess.diag.text(); text != "" {
			cause = fmt.Errorf("session ended (ssh: %s)", text)
		}
	}
	p.cfg.emit(p.start, SessionEvent{Kind: EventSessionLost, Session: s.index, Err: cause})

	p.mu.Lock()
	defer p.mu.Unlock()
	p.reaping--
	p.stats.Lost++
	if len(p.live) == 0 {
		// The next Acquire starts a fresh attempt.
		p.ready = false
	} else if p.mode == rampBackground && p.wantRamp && !p.rampDone && !p.dialing && !p.closed && p.ctx.Err() == nil {
		p.startDialerLocked(false)
	}
	p.rebalanceLocked()
	p.broadcastLocked()
}

func (p *SessionPool) removeLiveLocked(s *poolSession) {
	for i, ls := range p.live {
		if ls == s {
			p.live = append(p.live[:i], p.live[i+1:]...)
			return
		}
	}
}

// newLeaseLocked registers a file lease wanting up to want sessions and
// gives it its share of the idle sessions (see rebalanceLocked). It may
// return with no session yet; Acquire then waits for one.
func (p *SessionPool) newLeaseLocked(want int) *Lease {
	p.seq++
	p.acquired++
	l := &Lease{p: p, want: want, seq: p.seq, notify: make(chan struct{}, 1)}
	p.leases[l] = struct{}{}
	p.rebalanceLocked()
	return l
}

// newFirstLeaseLocked returns an AcquireFirst lease on the least-used live
// session. It never waits for an idle session and never receives more.
func (p *SessionPool) newFirstLeaseLocked() *Lease {
	p.seq++
	l := &Lease{p: p, want: 1, seq: p.seq, utility: true, notify: make(chan struct{}, 1)}
	p.leases[l] = struct{}{}
	p.assignLocked(l, p.leastUsedLocked(l))
	return l
}

// dropLeaseLocked unregisters a lease and hands its sessions on.
func (p *SessionPool) dropLeaseLocked(l *Lease) {
	if l.released {
		return
	}
	l.released = true
	delete(p.leases, l)
	for _, s := range l.assigned {
		s.users--
	}
	p.rebalanceLocked()
}

// assignLocked adds s to l and wakes l's Follow.
func (p *SessionPool) assignLocked(l *Lease, s *poolSession) {
	l.assigned = append(l.assigned, s)
	s.users++
	select {
	case l.notify <- struct{}{}:
	default:
	}
}

// leastUsedLocked returns the live session not yet in l with the fewest
// users (the lowest index among equals), or nil.
func (p *SessionPool) leastUsedLocked(l *Lease) *poolSession {
	var best *poolSession
	for _, s := range p.live {
		if l.has(s) {
			continue
		}
		if best == nil || s.users < best.users {
			best = s
		}
	}
	return best
}

// canGrowLocked reports whether the background ramp may still bring up
// another session for a lease that is waiting for one.
func (p *SessionPool) canGrowLocked() bool {
	return p.dialing && p.mode == rampBackground && !p.rampDone && !p.closed &&
		p.ctx.Err() == nil && len(p.live) < p.size
}

// fileLeasesLocked returns the registered file leases, oldest first.
func (p *SessionPool) fileLeasesLocked() []*Lease {
	var out []*Lease
	for l := range p.leases {
		if !l.utility {
			out = append(out, l)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].seq < out[j].seq })
	return out
}

// sharesLocked computes each file lease's share of the pool: the pool's
// capacity (its size while the background ramp can still grow it, else the
// live sessions) water-filled over the leases and the leases ExpectLeases
// still expects, each capped at its want. Leftover sessions go to the
// oldest leases first.
func (p *SessionPool) sharesLocked(files []*Lease) []int {
	capacity := p.size
	if !p.canGrowLocked() {
		capacity = len(p.live)
	}
	wants := make([]int, 0, len(files))
	maxWant := 1
	for _, l := range files {
		wants = append(wants, l.want)
		maxWant = max(maxWant, l.want)
	}
	for i := 0; i < p.expectedLeasesLocked(len(files)); i++ {
		wants = append(wants, maxWant)
	}
	return waterFill(wants, capacity)[:len(files)]
}

// expectedLeasesLocked is the number of file leases that ExpectLeases says
// are still coming while active file leases are registered: the free
// --jobs slots, at most the files not yet acquired.
func (p *SessionPool) expectedLeasesLocked(active int) int {
	if p.planConcurrent <= 0 {
		return 0
	}
	return max(0, min(p.planConcurrent-active, p.planTotal-p.acquired))
}

// waterFill splits capacity over wants one unit per round, in order, so
// shares differ by at most one and none exceeds its want.
func waterFill(wants []int, capacity int) []int {
	shares := make([]int, len(wants))
	for capacity > 0 {
		gave := false
		for i, w := range wants {
			if capacity == 0 {
				break
			}
			if shares[i] < w {
				shares[i]++
				capacity--
				gave = true
			}
		}
		if !gave {
			break
		}
	}
	return shares
}

// rebalanceLocked hands sessions to file leases. It runs on every change:
// a session added or lost, a lease created or released, the ramp ending.
//
//  1. Each idle live session goes to the lease furthest below its share
//     (a lease with no session first, then the largest deficit, then the
//     fewest sessions, then the oldest). A lease with no session takes an
//     idle session even beyond its share. A lease that already has a
//     session leaves one idle session for each lease ExpectLeases still
//     expects, so a file that starts a moment later (the next file of the
//     same wave) starts on an idle session instead of waiting for the ramp.
//  2. When the pool cannot grow any more, a lease that still has no
//     session shares the least-used live session. No other lease shares.
func (p *SessionPool) rebalanceLocked() {
	files := p.fileLeasesLocked()
	if len(files) == 0 {
		return
	}
	shares := p.sharesLocked(files)
	expected := p.expectedLeasesLocked(len(files))
	idle := 0
	for _, s := range p.live {
		if s.users == 0 {
			idle++
		}
	}
	changed := false
	for _, s := range p.live {
		if s.users > 0 {
			continue
		}
		best, bestHave := -1, 0
		for i, l := range files {
			have := l.liveLocked()
			if have >= l.want || (have > 0 && (have >= shares[i] || idle <= expected)) {
				continue
			}
			if best < 0 || leaseBefore(have, shares[i]-have, bestHave, shares[best]-bestHave) {
				best, bestHave = i, have
			}
		}
		if best < 0 {
			break
		}
		p.assignLocked(files[best], s)
		idle--
		changed = true
	}
	if !p.canGrowLocked() {
		for _, l := range files {
			if l.liveLocked() > 0 {
				continue
			}
			s := p.leastUsedLocked(l)
			if s == nil {
				break
			}
			p.assignLocked(l, s)
			changed = true
		}
	}
	if changed {
		p.broadcastLocked()
	}
}

// leaseBefore orders candidates for an idle session: a lease with no
// session first, then the larger deficit, then fewer sessions. Equal
// candidates keep their (oldest-first) order.
func leaseBefore(have, deficit, otherHave, otherDeficit int) bool {
	if (have == 0) != (otherHave == 0) {
		return have == 0
	}
	if deficit != otherDeficit {
		return deficit > otherDeficit
	}
	return have < otherHave
}

// Close stops dialing (aborting and reaping a dial in flight), tears every
// session down, and waits for all pool goroutines. Leases must have been
// released. It returns the first teardown error, except one caused by the
// cancellation of the pool's context (see teardownCausedByCancel).
func (p *SessionPool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	// Abort every dial in flight; each one settles (and reaps its process)
	// before the dialer goroutine, which dialWG waits for, returns.
	for _, cancel := range p.dialCancels {
		cancel()
	}
	p.broadcastLocked()
	p.mu.Unlock()
	p.dialWG.Wait()

	p.mu.Lock()
	all := append([]*poolSession(nil), p.sessions...)
	lost := make([]bool, len(all))
	for i, s := range all {
		s.dead = true
		lost[i] = s.lost
	}
	p.live = nil
	p.mu.Unlock()
	var first error
	for i, s := range all {
		err := s.shutdown()
		// p.ctx is cancelled here only from outside: p.stop runs below.
		if err != nil && first == nil && !lost[i] && !(p.ctx.Err() != nil && teardownCausedByCancel(err)) {
			first = err
		}
	}
	p.stop()
	p.watchWG.Wait()
	return first
}

// teardownCausedByCancel reports whether a session's teardown error, seen
// after the pool's context was cancelled, is the cancellation's doing:
// cancellation closes every session's read end and terminates its process,
// so the client and the process report closed pipes, a killed process, or
// the context error. Survivors of the process-group cleanup and pipes held
// open past the grace period are still real problems and stay reported.
func teardownCausedByCancel(err error) bool {
	return !errors.Is(err, process.ErrDescendantsAlive) && !errors.Is(err, exec.ErrWaitDelay)
}

// stopping reports whether the lease's pool is closing or its context has
// ended. Both close the pool's sessions, so a failure on a session seen
// once this holds is the teardown's doing, not the session's.
func (l *Lease) stopping() bool {
	l.p.mu.Lock()
	defer l.p.mu.Unlock()
	return l.p.closed || l.p.ctx.Err() != nil
}

// Lease is one transfer's share of a SessionPool. The clients it exposes
// are valid until Release; the caller must not retain them afterwards.
type Lease struct {
	p        *SessionPool
	want     int
	seq      int            // creation order
	utility  bool           // an AcquireFirst lease: one session, never more
	assigned []*poolSession // guarded by p.mu; only ever grows
	notify   chan struct{}
	released bool
}

// liveLocked counts the lease's sessions that are still usable.
func (l *Lease) liveLocked() int {
	n := 0
	for _, s := range l.assigned {
		if !s.dead {
			n++
		}
	}
	return n
}

// sessionIndexes returns the pool-wide indexes of the lease's sessions, in
// assignment order (for tests and diagnostics).
func (l *Lease) sessionIndexes() []int {
	l.p.mu.Lock()
	defer l.p.mu.Unlock()
	out := make([]int, 0, len(l.assigned))
	for _, s := range l.assigned {
		out = append(out, s.index)
	}
	return out
}

func (l *Lease) has(s *poolSession) bool {
	for _, a := range l.assigned {
		if a == s {
			return true
		}
	}
	return false
}

// Primary is the lease's first session, used for probes, metadata, and
// publish.
func (l *Lease) Primary() *sftp.Client {
	l.p.mu.Lock()
	defer l.p.mu.Unlock()
	return l.assigned[0].sess.client
}

// PrimaryIndex is the pool-wide index of the primary session.
func (l *Lease) PrimaryIndex() int {
	l.p.mu.Lock()
	defer l.p.mu.Unlock()
	return l.assigned[0].index
}

// Follow calls fn, from one goroutine, for every non-primary session
// assigned to the lease: first those assigned now, then each one that joins
// later. Sessions that are already dead are skipped. The returned stop
// function ends delivery and waits for an in-progress fn to return, so no
// fn call happens after stop returns.
func (l *Lease) Follow(fn func(session int, c *sftp.Client)) (stop func()) {
	quit := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		delivered := 1
		for {
			l.p.mu.Lock()
			var batch []*poolSession
			for _, s := range l.assigned[delivered:] {
				if !s.dead {
					batch = append(batch, s)
				}
			}
			delivered = len(l.assigned)
			l.p.mu.Unlock()
			for _, s := range batch {
				select {
				case <-quit:
					return
				default:
				}
				fn(s.index, s.sess.client)
			}
			select {
			case <-l.notify:
			case <-quit:
				return
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() { close(quit) })
		<-done
	}
}

// Release returns the lease's sessions to the pool. Sessions it leaves
// idle go straight to active leases below their share (see SessionPool).
func (l *Lease) Release() {
	p := l.p
	p.mu.Lock()
	defer p.mu.Unlock()
	p.dropLeaseLocked(l)
}

// withLease runs fn on a lease: from opts.Pool when the caller shares a
// pool, or from a private pool of opts.Streams sessions that is closed
// (stopping any background dial) before returning.
//
// Error precedence matches WithClients: context cancellation, then the
// callback's error, then the session/teardown failure.
func (o *TransferOptions) withLease(ctx context.Context, fn func(*Lease) error) error {
	if o.Pool != nil {
		l, err := o.Pool.Acquire(ctx, o.Streams)
		if err != nil {
			return err
		}
		cbErr := fn(l)
		l.Release()
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("multistream: sftp sessions interrupted: %w", err)
		}
		return cbErr
	}
	pool, err := NewSessionPool(ctx, o.SFTP, o.Streams)
	if err != nil {
		return err
	}
	l, err := pool.Acquire(ctx, o.Streams)
	if err != nil {
		_ = pool.Close()
		if ctx.Err() != nil {
			return fmt.Errorf("multistream: sftp sessions interrupted: %w", ctx.Err())
		}
		return err
	}
	cbErr := fn(l)
	l.Release()
	teardownErr := pool.Close()
	switch {
	case ctx.Err() != nil:
		return fmt.Errorf("multistream: sftp sessions interrupted: %w", ctx.Err())
	case cbErr != nil:
		return cbErr
	default:
		return teardownErr
	}
}
