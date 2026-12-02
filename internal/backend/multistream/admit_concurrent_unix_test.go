//go:build unix

package multistream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pkg/sftp"
)

// liveDialer is a Dial transport that counts a connection as live from the
// moment its dial starts until it is cleaned up (or the dial fails), like
// an ssh process that exists from exec to reap. Each dial takes delay.
type liveDialer struct {
	delay time.Duration

	mu         sync.Mutex
	live, peak int
	extra      func() int // other connections counted with this one (rsync stand-ins)
}

func (d *liveDialer) up(delta int) {
	d.mu.Lock()
	d.live += delta
	n := d.live
	if d.extra != nil {
		n += d.extra()
	}
	d.peak = max(d.peak, n)
	d.mu.Unlock()
}

func (d *liveDialer) counts() (live, peak int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.live, d.peak
}

func (d *liveDialer) dial(ctx context.Context) (io.ReadWriteCloser, func(), error) {
	d.up(1)
	select {
	case <-time.After(d.delay):
	case <-ctx.Done():
		d.up(-1)
		return nil, nil, ctx.Err()
	}
	c1, c2 := net.Pipe()
	srv, err := sftp.NewServer(c2)
	if err != nil {
		d.up(-1)
		return nil, nil, err
	}
	go func() {
		_ = srv.Serve()
		_ = c2.Close()
	}()
	var once sync.Once
	return c1, func() {
		once.Do(func() {
			_ = c1.Close()
			d.up(-1)
		})
	}, nil
}

// TestAdmitBudgetHoldsUnderConcurrentDials: two pools of 4 sessions, each
// dialing up to 4 at once, and two long-lived "rsync" connections share a
// budget of 7, so the second pool's ramp has to wait. The live connections
// (counted from dial start, including dials in flight) never exceed the
// budget; when the rsync stand-ins finish, the waiting dials take their
// slots; and every slot is back after Close. (A pool never gives a slot
// back before Close, so the second pool's first session is acquired only
// after the first pool's ramp has its slots; the executor reserves each
// stage's first slot for that reason.)
func TestAdmitBudgetHoldsUnderConcurrentDials(t *testing.T) {
	const capacity = 7
	budget := newTestBudget(capacity)
	var rsyncMu sync.Mutex
	rsyncLive := 0
	d := &liveDialer{delay: 20 * time.Millisecond, extra: func() int {
		rsyncMu.Lock()
		defer rsyncMu.Unlock()
		return rsyncLive
	}}
	var rsyncReleases []func()
	for i := 0; i < 2; i++ {
		rel, err := budget.admit(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		rsyncMu.Lock()
		rsyncLive++
		rsyncMu.Unlock()
		rsyncReleases = append(rsyncReleases, rel)
	}
	var pools []*SessionPool
	var leases []*Lease
	for i := 0; i < 2; i++ {
		p := newTestPool(t, context.Background(), SFTPConfig{Dial: d.dial, Admit: budget.admit, NoPrompt: true}, 4)
		pools = append(pools, p)
	}
	for _, p := range pools {
		l, err := p.Acquire(context.Background(), 4)
		if err != nil {
			t.Fatal(err)
		}
		leases = append(leases, l)
	}
	total := func() int {
		n := 0
		for _, p := range pools {
			n += p.Stats().Live
		}
		return n
	}
	waitFor(t, "the pools to fill the budget left by rsync", func() bool {
		_, _, waiting := budget.snapshot()
		return total() == capacity-2 && waiting > 0
	})
	// Give any dial that bypassed the budget time to show up.
	time.Sleep(100 * time.Millisecond)
	if n := total(); n != capacity-2 {
		t.Errorf("live sessions next to 2 rsync connections = %d, want %d", n, capacity-2)
	}
	for _, rel := range rsyncReleases {
		rsyncMu.Lock()
		rsyncLive--
		rsyncMu.Unlock()
		rel()
	}
	waitFor(t, "the pools to take the rsync slots", func() bool { return total() == capacity })
	for _, l := range leases {
		l.Release()
	}
	for _, p := range pools {
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
	}
	live, peak := d.counts()
	if peak > capacity {
		t.Errorf("peak live connections (sessions, dials in flight, rsync) = %d, want at most %d", peak, capacity)
	}
	if peak < capacity {
		t.Errorf("peak live connections = %d, want the budget %d to be used", peak, capacity)
	}
	if live != 0 {
		t.Errorf("connections live after Close = %d, want 0", live)
	}
	used, bpeak, waiting := budget.snapshot()
	if used != 0 || waiting != 0 || bpeak != capacity {
		t.Errorf("budget after Close: used %d waiting %d peak %d, want 0, 0, %d", used, waiting, bpeak, capacity)
	}
	for i, p := range pools {
		st := p.Stats()
		if st.Peak > 4 || st.Peak < 1 {
			t.Errorf("pool %d peak = %d, want 1..4", i, st.Peak)
		}
		if st.Started != st.Established+st.Failed {
			t.Errorf("pool %d stats %+v: started must count only admitted dials", i, st)
		}
	}
}

// TestAdmitAbortWhileWaitingAndInFlight: a pool of 8 with a budget of 3
// has session 0 up, two ramp dials admitted and in flight (held by the
// dialer), and two waiting for a slot. Close, cancellation, or Close while
// the in-flight dials complete aborts the waits and the dials, reaps
// everything, returns every slot, starts no new dial, and reports no
// failure for an aborted dial.
func TestAdmitAbortWhileWaitingAndInFlight(t *testing.T) {
	for _, how := range []string{"close", "cancel", "close-while-completing"} {
		t.Run(how, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			d := newSteppedDialer(1)
			budget := newTestBudget(3)
			events := &eventLog{}
			p := newTestPool(t, ctx, SFTPConfig{Dial: d.dial, Admit: budget.admit, OnEvent: events.add}, 8)
			l, err := p.Acquire(context.Background(), 8)
			if err != nil {
				t.Fatal(err)
			}
			waitFor(t, "2 dials in flight and 2 waiting for a slot", func() bool {
				_, dialing, _, _ := d.counts()
				_, _, admitting := budget.snapshot()
				return dialing == 2 && admitting == 2
			})
			p.mu.Lock()
			inFlight, admitting := p.inFlight, p.admitting
			p.mu.Unlock()
			if inFlight != 4 || admitting != 2 {
				t.Errorf("pool: %d dials reserved, %d waiting for admission; want 4 and 2", inFlight, admitting)
			}
			if st := p.Stats(); st.Started != 3 || st.Peak != 3 {
				t.Errorf("stats %+v: want 3 started (session 0 + 2 admitted) and a peak of 3 (waiting dials hold no connection)", st)
			}
			l.Release()
			switch how {
			case "cancel":
				cancel()
			case "close-while-completing":
				d.tokens <- struct{}{}
				d.tokens <- struct{}{}
			}
			done := make(chan error, 1)
			go func() { done <- p.Close() }()
			select {
			case <-done:
			case <-time.After(20 * time.Second):
				t.Fatal("Close hung with dials waiting for admission and in flight")
			}
			started, dialing, _, open := d.counts()
			if open != 0 || dialing != 0 {
				t.Errorf("after Close: %d connections open, %d dials in flight; want none", open, dialing)
			}
			if started != 3 {
				t.Errorf("dials started = %d, want 3 (none after the budget was full)", started)
			}
			if used, _, waiting := budget.snapshot(); used != 0 || waiting != 0 {
				t.Errorf("budget after Close: used %d waiting %d, want 0 and 0", used, waiting)
			}
			p.mu.Lock()
			live, inFlight, admitting := len(p.live), p.inFlight, p.admitting
			p.mu.Unlock()
			if live != 0 || inFlight != 0 || admitting != 0 {
				t.Errorf("after Close: %d live, %d in flight, %d admitting; want none", live, inFlight, admitting)
			}
			if how != "close-while-completing" {
				if failed := events.find(EventDialFailed); len(failed) != 0 {
					t.Errorf("aborted dials reported as failures: %+v", failed)
				}
			}
		})
	}
}

// TestAdmitGrantAfterAbortIsReturned: an Admit that grants a slot even
// though the dial's context ended (a budget that does not watch ctx while
// it hands out a slot) gets that slot back at once, and no dial starts.
func TestAdmitGrantAfterAbortIsReturned(t *testing.T) {
	var mu sync.Mutex
	grants, releases, blocked := 0, 0, 0
	admit := func(ctx context.Context) (func(), error) {
		mu.Lock()
		first := grants == 0
		if !first {
			blocked++
		}
		mu.Unlock()
		if !first {
			<-ctx.Done()
		}
		mu.Lock()
		grants++
		mu.Unlock()
		var once sync.Once
		return func() {
			once.Do(func() {
				mu.Lock()
				releases++
				mu.Unlock()
			})
		}, nil
	}
	d := newSteppedDialer(8)
	p := newTestPool(t, context.Background(), SFTPConfig{Dial: d.dial, Admit: admit}, 3)
	l, err := p.Acquire(context.Background(), 3)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "both ramp dials to wait for admission", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return blocked == 2
	})
	l.Release()
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if grants != 3 || releases != 3 {
		t.Errorf("grants %d releases %d, want 3 and 3", grants, releases)
	}
	if started, _, _, open := d.counts(); started != 1 || open != 0 {
		t.Errorf("dials started %d, open %d; want 1 and 0", started, open)
	}
	if st := p.Stats(); st.Started != 1 || st.Failed != 0 {
		t.Errorf("stats %+v, want 1 started and no failure", st)
	}
}

// TestAdmitSlotReturnedOnFailedDials: a slot is returned as soon as a
// failed dial has been reaped, so the budget holds exactly one slot per
// live session: after concurrent ramp dials that fail, after a BatchMode
// probe that times out (the eager ramp then takes its slot), and after
// background dials that time out.
func TestAdmitSlotReturnedOnFailedDials(t *testing.T) {
	t.Run("concurrent-failures", func(t *testing.T) {
		d := newSteppedDialer(8)
		d.failFrom = 2
		budget := newTestBudget(8)
		p := newTestPool(t, context.Background(), SFTPConfig{Dial: d.dial, Admit: budget.admit}, 6)
		l, err := p.Acquire(context.Background(), 6)
		if err != nil {
			t.Fatal(err)
		}
		waitFor(t, "the ramp to stop", func() bool {
			p.mu.Lock()
			defer p.mu.Unlock()
			return !p.dialing && p.rampDone
		})
		st := p.Stats()
		if used, _, _ := budget.snapshot(); used != st.Live || st.Live != 2 {
			t.Errorf("budget used %d with %d live sessions (stats %+v), want 2 and 2", used, st.Live, st)
		}
		l.Release()
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		if used, _, _ := budget.snapshot(); used != 0 {
			t.Errorf("budget used after Close = %d, want 0", used)
		}
	})
	t.Run("probe-timeout", func(t *testing.T) {
		withDialGrace(t, 200*time.Millisecond)
		dir := t.TempDir()
		budget := newTestBudget(8)
		cfg := helperConfig(t, dir, envHangBatch+"=1")
		cfg.Admit = budget.admit
		p := newTestPool(t, context.Background(), cfg, 3)
		if err := p.Warm(context.Background()); err != nil {
			t.Fatal(err)
		}
		st := p.Stats()
		if used, _, _ := budget.snapshot(); used != st.Live || st.Live != 3 || st.Started != 4 {
			t.Errorf("budget used %d, stats %+v; want 3 used, 3 live, 4 started (the timed-out probe's slot came back)", used, st)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		if used, _, _ := budget.snapshot(); used != 0 {
			t.Errorf("budget used after Close = %d, want 0", used)
		}
		assertAllDead(t, dir, 4)
	})
	t.Run("background-timeout", func(t *testing.T) {
		withDialGrace(t, 200*time.Millisecond)
		dir := t.TempDir()
		never := filepath.Join(t.TempDir(), "never")
		budget := newTestBudget(8)
		events := &eventLog{}
		cfg := helperConfig(t, dir, envGateFrom+"=2", envGate+"="+never)
		cfg.NoPrompt = true
		cfg.Admit = budget.admit
		cfg.OnEvent = events.add
		p := newTestPool(t, context.Background(), cfg, 4)
		l, err := p.Acquire(context.Background(), 4)
		if err != nil {
			t.Fatal(err)
		}
		waitFor(t, "the ramp dials to time out", func() bool { return len(events.find(EventDialFailed)) == 3 })
		waitFor(t, "the ramp to stop", func() bool {
			p.mu.Lock()
			defer p.mu.Unlock()
			return !p.dialing
		})
		for _, ev := range events.find(EventDialFailed) {
			if !errors.Is(ev.Err, errDialTimeout) {
				t.Errorf("failure %+v, want a dial timeout", ev)
			}
		}
		if used, _, _ := budget.snapshot(); used != 1 {
			t.Errorf("budget used = %d with one live session, want 1", used)
		}
		l.Release()
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		if used, _, _ := budget.snapshot(); used != 0 {
			t.Errorf("budget used after Close = %d, want 0", used)
		}
		assertAllDead(t, dir, 4)
	})
}

// TestNoPromptConcurrentDials: a NoPrompt pool over ssh with a 150 ms login
// dials session 0 with BatchMode for AcquireFirst and nothing else; Warm
// then starts the ramp with no probe, 4 BatchMode dials at once, each
// admitted into the budget. The pool never leaves background mode.
func TestNoPromptConcurrentDials(t *testing.T) {
	dir := t.TempDir()
	budget := newTestBudget(16)
	cfg := helperConfig(t, dir, envDialDelayMS+"=150")
	cfg.NoPrompt = true
	cfg.Admit = budget.admit
	events := &eventLog{}
	cfg.OnEvent = events.add
	p := newTestPool(t, context.Background(), cfg, 6)
	first, err := p.AcquireFirst(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.Primary().Stat("/"); err != nil {
		t.Fatal(err)
	}
	first.Release()
	if st := p.Stats(); st.Started != 1 || st.Established != 1 {
		t.Errorf("after AcquireFirst: stats %+v, want exactly session 0", st)
	}
	if err := p.Warm(context.Background()); err != nil {
		t.Fatal(err)
	}
	l, err := p.Acquire(context.Background(), 6)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the full pool", func() bool { return p.Stats().Established == 6 })
	p.mu.Lock()
	mode := p.mode
	p.mu.Unlock()
	if mode != rampBackground {
		t.Errorf("mode = %v, want background", mode)
	}
	if used, peak, _ := budget.snapshot(); used != 6 || peak != 6 {
		t.Errorf("budget used %d peak %d, want 6 and 6", used, peak)
	}
	l.Release()
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	ivs := dialIntervals(t, events)
	var ramp []*dialInterval
	for i := 0; i < 6; i++ {
		iv := ivs[i]
		if iv == nil || iv.ended != EventSessionReady {
			t.Fatalf("session %d: %+v, want a ready dial", i, iv)
		}
		if iv.ev.Probe || !iv.ev.BatchMode {
			t.Errorf("session %d flags %+v, want BatchMode and no probe", i, iv.ev)
		}
		if i > 0 {
			ramp = append(ramp, iv)
		}
	}
	if got := maxOverlap(ramp); got != DefaultDialConcurrency {
		t.Errorf("ramp dials in flight at once = %d, want %d", got, DefaultDialConcurrency)
	}
	for i, a := range sftpArgvs(t, dir) {
		if !argvHasBatchMode(a) {
			t.Errorf("dial %d %q lacks BatchMode under NoPrompt", i, a)
		}
	}
	if used, _, _ := budget.snapshot(); used != 0 {
		t.Errorf("budget used after Close = %d, want 0", used)
	}
	assertAllDead(t, dir, 6)
}

// TestNoPromptNeverEager: under NoPrompt a server that rejects BatchMode
// fails session 0 (with the authentication cause) instead of making the
// pool probe and fall back to its eager ramp, whose logins could prompt.
// Every attempt, the fresh one included, stays BatchMode, and a pool whose
// ramp then fails keeps background mode.
func TestNoPromptNeverEager(t *testing.T) {
	t.Run("rejected", func(t *testing.T) {
		dir := t.TempDir()
		budget := newTestBudget(8)
		cfg := helperConfig(t, dir, envRejectBatch+"=1")
		cfg.NoPrompt = true
		cfg.Admit = budget.admit
		events := &eventLog{}
		cfg.OnEvent = events.add
		p := newTestPool(t, context.Background(), cfg, 4)
		for attempt := 0; attempt < 2; attempt++ {
			err := p.Warm(context.Background())
			if err == nil || !strings.Contains(err.Error(), "authentication") {
				t.Fatalf("Warm attempt %d = %v, want the authentication failure", attempt, err)
			}
		}
		p.mu.Lock()
		mode := p.mode
		p.mu.Unlock()
		if mode != rampBackground {
			t.Errorf("mode = %v, want background", mode)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		argvs := sftpArgvs(t, dir)
		if len(argvs) != 2 {
			t.Fatalf("sftp dials = %d, want 2 (one per attempt, no probe, no eager dial)", len(argvs))
		}
		for i, a := range argvs {
			if !argvHasBatchMode(a) {
				t.Errorf("dial %d %q lacks BatchMode under NoPrompt", i, a)
			}
		}
		for _, ev := range events.find(EventDialStart) {
			if ev.Probe || ev.Ramp {
				t.Errorf("dial %+v after a rejected session 0", ev)
			}
		}
		if used, _, _ := budget.snapshot(); used != 0 {
			t.Errorf("budget used = %d, want 0", used)
		}
	})
	t.Run("ramp-fails", func(t *testing.T) {
		dir := t.TempDir()
		cfg := helperConfig(t, dir, envFailFrom+"=2")
		cfg.NoPrompt = true
		p := newTestPool(t, context.Background(), cfg, 5)
		if err := p.Warm(context.Background()); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "the ramp to stop", func() bool {
			p.mu.Lock()
			defer p.mu.Unlock()
			return !p.dialing && p.rampDone
		})
		p.mu.Lock()
		mode, eager := p.mode, p.eagerDone
		p.mu.Unlock()
		if mode != rampBackground || eager {
			t.Errorf("mode %v eagerDone %v, want background and false", mode, eager)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		for i, a := range sftpArgvs(t, dir) {
			if !argvHasBatchMode(a) {
				t.Errorf("dial %d %q lacks BatchMode under NoPrompt", i, a)
			}
		}
	})
}

// String makes rampMode readable in failures.
func (m rampMode) String() string {
	switch m {
	case rampUndecided:
		return "undecided"
	case rampBackground:
		return "background"
	case rampEager:
		return "eager"
	}
	return fmt.Sprintf("rampMode(%d)", int(m))
}
