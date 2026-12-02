package multistream

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/pkg/sftp"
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

	closeOnce sync.Once
	closeErr  error
}

// shutdown tears the session down and reaps its process, exactly once.
func (s *poolSession) shutdown() error {
	s.closeOnce.Do(func() {
		s.closeErr = s.sess.close()
		s.cancel()
	})
	return s.closeErr
}

// SessionPool is a set of SFTP sessions to one destination that grows to a
// fixed size while it is in use and can be shared by several concurrent file
// transfers (each lease opens its own file handles on the shared clients).
//
// # Ramp-up
//
// One dialer goroutine dials sessions strictly one after another — never two
// at the same time — so at most one interactive prompt can ever be pending
// per pool. The first session is dialed exactly as before (it may prompt).
// What happens next depends on whether the configuration can prompt:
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
//     turn, as before) and leases are granted only after that batch.
//
// Background dials never print ssh's stderr; their failures are reported
// through SFTPConfig.OnEvent with the captured stderr in the error.
//
// # Failure semantics
//
//   - The first session of an attempt failing fails every Acquire waiting
//     on that attempt, exactly like a failed WithClients. The next Acquire
//     starts a new attempt.
//   - Any later dial failing (background or eager) stops the ramp: the pool
//     keeps the sessions it has, reports EventDialFailed, and never retries
//     ramp dials, so a server-side session limit cannot cause a dial storm.
//   - A session that ends on its own is reaped, reported as
//     EventSessionLost, and never handed out again. Files already using it
//     see I/O errors and fail exactly as they would have with a private
//     session; no chunk on it can be checkpointed, because the durability
//     barrier (fsync) fails too. In background mode the pool dials a
//     replacement unless the ramp was stopped.
//
// The pool never holds more than size sessions, counting a dial in flight.
// Every process (including one still dialing) is reaped by Close or by
// cancellation of the context passed to NewSessionPool.
type SessionPool struct {
	cfg   SFTPConfig
	argv  []string // ssh argv; nil for the Dial transport
	size  int
	ctx   context.Context
	stop  context.CancelFunc
	start time.Time

	mu         sync.Mutex
	changed    chan struct{} // closed and replaced on every state change
	sessions   []*poolSession
	live       []*poolSession
	leases     map[*Lease]struct{}
	next       int
	mode       rampMode
	dialing    bool // the dialer goroutine is running
	inFlight   bool // a dial is in progress right now
	dialCancel context.CancelFunc
	gen        int
	failedGen  int
	failErr    error
	ready      bool
	rampDone   bool // a later dial failed: no more ramp dials
	closed     bool
	stats      PoolStats

	dialWG  sync.WaitGroup
	watchWG sync.WaitGroup
}

// PoolStats summarizes a pool's lifetime, for tests and diagnostics.
type PoolStats struct {
	// Started counts dial attempts (successful or not).
	Started int
	// Established counts sessions whose handshake succeeded.
	Established int
	// Failed counts failed dials, Lost sessions that ended on their own.
	Failed, Lost int
	// Live is the number of sessions currently usable, Peak the largest
	// number of sessions ever held at once (including a dial in flight).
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
	pctx, stop := context.WithCancel(ctx)
	p := &SessionPool{
		cfg: cfg, argv: argv, size: size, ctx: pctx, stop: stop,
		start: time.Now(), changed: make(chan struct{}),
		leases: map[*Lease]struct{}{}, failedGen: -1,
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

func (p *SessionPool) notePeakLocked() {
	n := len(p.live)
	if p.inFlight {
		n++
	}
	if n > p.stats.Peak {
		p.stats.Peak = n
	}
}

// Acquire returns a lease on up to want sessions (clamped to 1..size). It
// waits until the pool is ready: the first session is up and, for ssh, the
// interactive-auth decision is made (see SessionPool). It never waits for a
// background ramp. The lease's primary session is the least-used live one.
func (p *SessionPool) Acquire(ctx context.Context, want int) (*Lease, error) {
	if ctx == nil {
		return nil, errors.New("multistream: nil context")
	}
	want = max(1, min(want, p.size))
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("multistream: sftp sessions cancelled before starting: %w", err)
	}
	p.mu.Lock()
	myGen := -1
	for {
		if p.closed {
			p.mu.Unlock()
			return nil, ErrSessionPoolClosed
		}
		if err := p.ctx.Err(); err != nil {
			p.mu.Unlock()
			return nil, fmt.Errorf("multistream: sftp sessions interrupted: %w", err)
		}
		if p.ready && len(p.live) > 0 {
			l := p.newLeaseLocked(want)
			p.mu.Unlock()
			return l, nil
		}
		// An attempt this caller waited for (or a later one) failed.
		if myGen >= 0 && p.failedGen >= myGen {
			err := p.failErr
			p.mu.Unlock()
			return nil, err
		}
		if !p.dialing {
			p.startDialerLocked(true)
			myGen = p.gen
		} else if myGen < 0 {
			myGen = p.gen
		}
		ch := p.changed
		p.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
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

// dial establishes one session. The process context is a child of the pool
// context, cancelled only after the session is torn down (or by Close, to
// abort a dial in flight).
func (p *SessionPool) dial(batch, ramp, background, probe bool) (*poolSession, error) {
	p.mu.Lock()
	if p.closed || p.ctx.Err() != nil {
		p.mu.Unlock()
		return nil, ErrSessionPoolClosed
	}
	idx := p.next
	p.next++
	p.stats.Started++
	dctx, cancel := context.WithCancel(p.ctx)
	p.dialCancel = cancel
	p.inFlight = true
	p.notePeakLocked()
	p.mu.Unlock()

	ev := SessionEvent{Session: idx, Ramp: ramp, Background: background, Probe: probe, BatchMode: batch && p.argv != nil}
	ev.Kind = EventDialStart
	p.cfg.emit(p.start, ev)
	argv := p.argv
	if batch && argv != nil {
		argv = batchModeArgv(argv)
	}
	// A BatchMode dial cannot prompt, so its stderr is never needed on the
	// terminal; a failure carries it in the error instead.
	s, err := p.cfg.startSessionQuiet(dctx, argv, batch || background || probe)

	p.mu.Lock()
	p.dialCancel = nil
	p.inFlight = false
	stopping := p.closed || p.ctx.Err() != nil
	if err != nil {
		p.stats.Failed++
	}
	p.mu.Unlock()
	if err != nil {
		cancel()
		err = fmt.Errorf("multistream: sftp session %d: %w", idx, err)
		if !stopping {
			// A dial aborted by Close or cancellation is not a failure.
			ev.Kind, ev.Err = EventDialFailed, err
			p.cfg.emit(p.start, ev)
		}
		return nil, err
	}
	ev.Kind = EventSessionReady
	p.cfg.emit(p.start, ev)
	return &poolSession{index: idx, sess: s, cancel: cancel}, nil
}

// addLocked registers an established session, hands it to leases that want
// more sessions, and starts its liveness watcher. It reports false when the
// pool closed meanwhile; the caller then shuts the session down.
func (p *SessionPool) addLocked(s *poolSession) bool {
	if p.closed {
		return false
	}
	p.stats.Established++
	p.sessions = append(p.sessions, s)
	p.live = append(p.live, s)
	p.notePeakLocked()
	p.watchWG.Add(1)
	go p.watch(s)
	p.assignIdleLocked()
	p.broadcastLocked()
	return true
}

// dialer is the only goroutine that dials. It runs one attempt (fresh) or
// one ramp continuation, then exits.
func (p *SessionPool) dialer(gen int, fresh bool) {
	defer p.dialWG.Done()
	finish := func(err error) {
		p.mu.Lock()
		p.dialing = false
		switch {
		case len(p.live) > 0:
			p.ready = true
		case fresh:
			if err == nil {
				err = errors.New("multistream: sftp sessions ended during setup")
			}
			p.failedGen, p.failErr = gen, err
		}
		p.broadcastLocked()
		p.mu.Unlock()
	}
	keep := func(s *poolSession) bool {
		p.mu.Lock()
		ok := p.addLocked(s)
		p.mu.Unlock()
		if !ok {
			_ = s.shutdown()
		}
		return ok
	}

	p.mu.Lock()
	mode := p.mode
	p.mu.Unlock()

	if fresh {
		// Session-0 semantics. Once the pool has proven it can dial without
		// prompting, even a fresh attempt uses BatchMode, because other
		// files' progress may be on screen.
		s, err := p.dial(mode == rampBackground, false, false, false)
		if err != nil {
			finish(err)
			return
		}
		if !keep(s) {
			finish(nil)
			return
		}
		if mode == rampUndecided {
			mode = p.decideMode()
		}
	}

	if mode == rampBackground {
		// Leases may start now; the rest of the ramp runs behind them.
		p.mu.Lock()
		if len(p.live) > 0 {
			p.ready = true
			p.broadcastLocked()
		}
		p.mu.Unlock()
	}
	p.ramp(mode)
	finish(nil)
}

// decideMode runs once, right after the pool's first session: it chooses
// background ramp-up only when no later dial can prompt.
func (p *SessionPool) decideMode() rampMode {
	mode := rampEager
	switch {
	case p.argv == nil:
		// The daemon transport never prompts.
		mode = rampBackground
	case p.size == 1:
		// Nothing to ramp. Staying eager keeps a later fresh attempt free
		// of BatchMode, because nothing proved that ssh needs no input.
	default:
		if s, err := p.dial(true, false, false, true); err == nil {
			mode = rampBackground
			if !p.keepProbe(s) {
				return mode
			}
		}
	}
	p.mu.Lock()
	p.mode = mode
	p.mu.Unlock()
	return mode
}

func (p *SessionPool) keepProbe(s *poolSession) bool {
	p.mu.Lock()
	ok := p.addLocked(s)
	p.mu.Unlock()
	if !ok {
		_ = s.shutdown()
	}
	return ok
}

// ramp dials sessions one at a time until the pool is full, it is closed,
// or a dial fails.
func (p *SessionPool) ramp(mode rampMode) {
	background := mode == rampBackground
	for {
		p.mu.Lock()
		stop := p.closed || p.rampDone || p.ctx.Err() != nil || len(p.live) >= p.size
		p.mu.Unlock()
		if stop {
			return
		}
		s, err := p.dial(background, true, background, false)
		if err != nil {
			p.mu.Lock()
			if !p.closed && p.ctx.Err() == nil {
				p.rampDone = true
			}
			p.mu.Unlock()
			return
		}
		p.mu.Lock()
		ok := p.addLocked(s)
		p.mu.Unlock()
		if !ok {
			_ = s.shutdown()
			return
		}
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
	cancelled := p.ctx.Err() != nil
	p.mu.Unlock()

	// Reap before a replacement can be dialed, so the live+dialing count
	// never exceeds the pool size.
	_ = s.shutdown()
	if cancelled {
		// Cancellation tore the session down; that is not a loss to report.
		p.mu.Lock()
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
	p.stats.Lost++
	if len(p.live) == 0 {
		// The next Acquire starts a fresh attempt.
		p.ready = false
	} else if p.mode == rampBackground && !p.rampDone && !p.dialing && !p.closed && p.ctx.Err() == nil {
		p.startDialerLocked(false)
	}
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

// newLeaseLocked assigns up to want live sessions, least-used first.
func (p *SessionPool) newLeaseLocked(want int) *Lease {
	cands := append([]*poolSession(nil), p.live...)
	sort.SliceStable(cands, func(i, j int) bool { return cands[i].users < cands[j].users })
	l := &Lease{p: p, want: want, notify: make(chan struct{}, 1)}
	for _, s := range cands[:min(want, len(cands))] {
		l.assigned = append(l.assigned, s)
		s.users++
	}
	p.leases[l] = struct{}{}
	return l
}

// assignIdleLocked hands every unused live session to the lease that is
// furthest below its wanted session count.
func (p *SessionPool) assignIdleLocked() {
	for _, s := range p.live {
		if s.users > 0 {
			continue
		}
		var best *Lease
		for l := range p.leases {
			if l.want-len(l.assigned) <= 0 || l.has(s) {
				continue
			}
			if best == nil || l.want-len(l.assigned) > best.want-len(best.assigned) {
				best = l
			}
		}
		if best == nil {
			return
		}
		best.assigned = append(best.assigned, s)
		s.users++
		select {
		case best.notify <- struct{}{}:
		default:
		}
	}
}

// Close stops dialing (aborting and reaping a dial in flight), tears every
// session down, and waits for all pool goroutines. Leases must have been
// released. It returns the first teardown error.
func (p *SessionPool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	if p.dialCancel != nil {
		p.dialCancel()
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
		if err := s.shutdown(); err != nil && first == nil && !lost[i] {
			first = err
		}
	}
	p.stop()
	p.watchWG.Wait()
	return first
}

// Lease is one transfer's share of a SessionPool. The clients it exposes
// are valid until Release; the caller must not retain them afterwards.
type Lease struct {
	p        *SessionPool
	want     int
	assigned []*poolSession // guarded by p.mu
	notify   chan struct{}
	released bool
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

// Release returns the lease's sessions to the pool. Idle sessions are
// handed to other leases that want more.
func (l *Lease) Release() {
	p := l.p
	p.mu.Lock()
	defer p.mu.Unlock()
	if l.released {
		return
	}
	l.released = true
	delete(p.leases, l)
	for _, s := range l.assigned {
		s.users--
	}
	p.assignIdleLocked()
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
