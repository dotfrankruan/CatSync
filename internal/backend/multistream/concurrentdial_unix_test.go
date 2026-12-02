//go:build unix

package multistream

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"
)

// dialInterval is one dial's [start, end] from its timing events.
type dialInterval struct {
	session    int
	start, end time.Duration
	ev         SessionEvent // the start event (flags)
	ended      SessionEventKind
}

// dialIntervals pairs every EventDialStart with its EventSessionReady or
// EventDialFailed. Each dial must have exactly one start and at most one
// end.
func dialIntervals(t *testing.T, events *eventLog) map[int]*dialInterval {
	t.Helper()
	out := map[int]*dialInterval{}
	events.mu.Lock()
	defer events.mu.Unlock()
	for _, ev := range events.evs {
		switch ev.Kind {
		case EventDialStart:
			if _, dup := out[ev.Session]; dup {
				t.Errorf("session %d: two dial_start events", ev.Session)
			}
			out[ev.Session] = &dialInterval{session: ev.Session, start: ev.Elapsed, ev: ev}
		case EventSessionReady, EventDialFailed:
			d := out[ev.Session]
			if d == nil {
				t.Errorf("session %d: %v before dial_start", ev.Session, ev.Kind)
				continue
			}
			if d.ended != 0 {
				t.Errorf("session %d: %v after %v", ev.Session, ev.Kind, d.ended)
			}
			d.end, d.ended = ev.Elapsed, ev.Kind
		}
	}
	return out
}

// maxOverlap returns the largest number of the intervals that are in
// progress at the same instant.
func maxOverlap(ivs []*dialInterval) int {
	type edge struct {
		at    time.Duration
		delta int
	}
	var edges []edge
	for _, iv := range ivs {
		edges = append(edges, edge{iv.start, 1}, edge{iv.end, -1})
	}
	// Ends sort before starts at the same instant: touching intervals do
	// not overlap.
	sort.Slice(edges, func(i, j int) bool {
		if edges[i].at != edges[j].at {
			return edges[i].at < edges[j].at
		}
		return edges[i].delta < edges[j].delta
	})
	n, peak := 0, 0
	for _, e := range edges {
		n += e.delta
		peak = max(peak, n)
	}
	return peak
}

func overlaps(a, b *dialInterval) bool { return a.start < b.end && b.start < a.end }

// TestPoolBackgroundDialsOverlapBounded: over ssh with a 150 ms login, the
// first session and the BatchMode probe are dialed alone, one after the
// other; the remaining ramp dials then run concurrently, at most
// DialConcurrency at once. Every dial has one start and one ready event
// with its own flags, and every ramp dial uses BatchMode.
func TestPoolBackgroundDialsOverlapBounded(t *testing.T) {
	for _, tc := range []struct {
		size, limit, want int
	}{
		{size: 6, limit: 0, want: DefaultDialConcurrency}, // 4 ramp dials, all at once
		{size: 8, limit: 0, want: DefaultDialConcurrency}, // 6 ramp dials, 4 at once
		{size: 6, limit: 2, want: 2},
		{size: 4, limit: 1, want: 1}, // DialConcurrency 1: sequential
	} {
		t.Run(fmt.Sprintf("size=%d,limit=%d", tc.size, tc.limit), func(t *testing.T) {
			dir := t.TempDir()
			cfg := helperConfig(t, dir, envDialDelayMS+"=150")
			cfg.DialConcurrency = tc.limit
			events := &eventLog{}
			cfg.OnEvent = events.add
			p := newTestPool(t, context.Background(), cfg, tc.size)
			l, err := p.Acquire(context.Background(), tc.size)
			if err != nil {
				t.Fatal(err)
			}
			waitFor(t, "the full pool", func() bool { return p.Stats().Established == tc.size })
			waitFor(t, "every session on the lease", func() bool {
				p.mu.Lock()
				defer p.mu.Unlock()
				return l.liveLocked() == tc.size
			})
			l.Release()
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
			ivs := dialIntervals(t, events)
			if len(ivs) != tc.size {
				t.Fatalf("dials = %d, want %d", len(ivs), tc.size)
			}
			var ramp []*dialInterval
			for i := 0; i < tc.size; i++ {
				iv := ivs[i]
				if iv == nil || iv.ended != EventSessionReady {
					t.Fatalf("session %d: interval %+v, want a ready dial", i, iv)
				}
				switch i {
				case 0:
					if iv.ev.Ramp || iv.ev.Probe || iv.ev.BatchMode {
						t.Errorf("session 0 flags %+v, want an interactive first dial", iv.ev)
					}
				case 1:
					if !iv.ev.Probe || !iv.ev.BatchMode || iv.ev.Ramp {
						t.Errorf("session 1 flags %+v, want the BatchMode probe", iv.ev)
					}
				default:
					if !iv.ev.Ramp || !iv.ev.Background || !iv.ev.BatchMode {
						t.Errorf("session %d flags %+v, want a background BatchMode ramp dial", i, iv.ev)
					}
					ramp = append(ramp, iv)
				}
			}
			for _, first := range []*dialInterval{ivs[0], ivs[1]} {
				for _, other := range ivs {
					if other != first && overlaps(first, other) {
						t.Errorf("session %d [%v, %v] overlaps session %d [%v, %v]; the first session and the probe dial alone",
							first.session, first.start, first.end, other.session, other.start, other.end)
					}
				}
			}
			if got := maxOverlap(ramp); got != tc.want {
				t.Errorf("ramp dials in flight at once = %d, want %d", got, tc.want)
			}
			if st := p.Stats(); st.Peak > tc.size {
				t.Errorf("peak sessions = %d, want at most %d", st.Peak, tc.size)
			}
			argvs := sftpArgvs(t, dir)
			for i, a := range argvs {
				if got, want := argvHasBatchMode(a), i > 0; got != want {
					t.Errorf("dial %d BatchMode = %v, want %v", i, got, want)
				}
			}
			assertAllDead(t, dir, tc.size)
		})
	}
}

// TestPoolEagerDialsStaySequential: when the probe fails (ssh may prompt),
// the first session, the probe, and every eager dial run strictly one after
// another, never overlapping, and only the probe uses BatchMode.
func TestPoolEagerDialsStaySequential(t *testing.T) {
	dir := t.TempDir()
	cfg := helperConfig(t, dir, envRejectBatch+"=1", envDialDelayMS+"=50")
	events := &eventLog{}
	cfg.OnEvent = events.add
	const size = 6
	p := newTestPool(t, context.Background(), cfg, size)
	if err := p.Warm(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st := p.Stats(); st.Established != size || st.Failed != 1 {
		t.Fatalf("stats after eager Warm = %+v, want %d sessions and the failed probe", st, size)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	ivs := dialIntervals(t, events)
	var all []*dialInterval
	for _, iv := range ivs {
		if iv.ended == 0 {
			t.Errorf("session %d: dial never ended", iv.session)
		}
		if iv.ev.Background {
			t.Errorf("session %d dialed in the background in eager mode", iv.session)
		}
		all = append(all, iv)
	}
	if len(all) != size+1 {
		t.Fatalf("dials = %d, want %d", len(all), size+1)
	}
	if got := maxOverlap(all); got != 1 {
		t.Errorf("eager dials in flight at once = %d, want 1", got)
	}
	for i, a := range sftpArgvs(t, dir) {
		if got, want := argvHasBatchMode(a), i == 1; got != want {
			t.Errorf("dial %d BatchMode = %v, want %v", i, got, want)
		}
	}
	assertAllDead(t, dir, size+1)
}

// TestPoolConcurrentDialsBoundedDaemon: on a Dial transport the pool keeps
// exactly DialConcurrency dials in flight while it can grow, starts the
// next as soon as one settles, and never exceeds the bound or the size.
func TestPoolConcurrentDialsBoundedDaemon(t *testing.T) {
	for _, limit := range []int{0, 1, 3} {
		t.Run(fmt.Sprintf("limit=%d", limit), func(t *testing.T) {
			want := limit
			if want == 0 {
				want = DefaultDialConcurrency
			}
			const size = 8
			d := newSteppedDialer(1)
			counter := &sessionCounter{}
			p := newTestPool(t, context.Background(), SFTPConfig{Dial: d.dial, DialConcurrency: limit, OnSession: counter.observe}, size)
			defer p.Close()
			if err := p.Warm(context.Background()); err != nil {
				t.Fatal(err)
			}
			for established := 1; established < size; established++ {
				gated := min(want, size-established)
				waitFor(t, fmt.Sprintf("%d gated dials", gated), func() bool {
					_, waiting, _, _ := d.counts()
					return waiting == gated
				})
				// No dial beyond the bound starts while these wait.
				time.Sleep(20 * time.Millisecond)
				if started, waiting, _, _ := d.counts(); started != established+gated || waiting != gated {
					t.Fatalf("with %d established: %d dials started, %d waiting; want %d and %d",
						established, started, waiting, established+gated, gated)
				}
				d.step(t, p)
			}
			time.Sleep(20 * time.Millisecond)
			started, _, peak, open := d.counts()
			if started != size || open != size {
				t.Errorf("dials started = %d, open = %d, want %d each", started, open, size)
			}
			if peak != want {
				t.Errorf("peak dials in flight = %d, want %d", peak, want)
			}
			if st := p.Stats(); st.Peak != size || st.Established != size {
				t.Errorf("stats = %+v, want %d established and peak %d", st, size, size)
			}
			if _, peak := counter.snapshot(); peak > size {
				t.Errorf("peak open sessions = %d, want at most %d", peak, size)
			}
		})
	}
}

// TestPoolCloseWithConcurrentDialsInFlight: Close or cancellation while
// several dials are in flight aborts all of them and reaps every
// connection, including dials that complete during Close; no session joins
// the pool or a lease after Close, and no abort is reported as a failure.
func TestPoolCloseWithConcurrentDialsInFlight(t *testing.T) {
	for _, how := range []string{"close", "cancel", "close-while-completing"} {
		t.Run(how, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			d := newSteppedDialer(1)
			counter := &sessionCounter{}
			events := &eventLog{}
			p := newTestPool(t, ctx, SFTPConfig{Dial: d.dial, OnSession: counter.observe, OnEvent: events.add}, 8)
			l, err := p.Acquire(context.Background(), 8)
			if err != nil {
				t.Fatal(err)
			}
			waitFor(t, "concurrent dials", func() bool {
				_, waiting, _, _ := d.counts()
				return waiting == DefaultDialConcurrency
			})
			l.Release()
			switch how {
			case "cancel":
				cancel()
			case "close-while-completing":
				// Let every gated dial complete while Close runs.
				for i := 0; i < DefaultDialConcurrency; i++ {
					d.tokens <- struct{}{}
				}
			}
			done := make(chan error, 1)
			go func() { done <- p.Close() }()
			select {
			case <-done:
			case <-time.After(20 * time.Second):
				t.Fatal("Close hung with dials in flight")
			}
			started, waiting, _, open := d.counts()
			if open != 0 || waiting != 0 {
				t.Errorf("after Close: %d connections open, %d dials waiting; want none", open, waiting)
			}
			if o, _ := counter.snapshot(); o != 0 {
				t.Errorf("open sessions after Close = %d, want 0", o)
			}
			// Dials that completed before Close made room for more; none
			// can start once Close has begun.
			limit := 1 + DefaultDialConcurrency
			if how == "close-while-completing" {
				limit = 8
			}
			if started > limit {
				t.Errorf("dials started = %d, want at most %d", started, limit)
			}
			p.mu.Lock()
			live, inFlight := len(p.live), p.inFlight
			p.mu.Unlock()
			if live != 0 || inFlight != 0 {
				t.Errorf("after Close: %d live, %d in flight; want none", live, inFlight)
			}
			if how != "close-while-completing" {
				if failed := events.find(EventDialFailed); len(failed) != 0 {
					t.Errorf("aborted dials reported as failures: %+v", failed)
				}
			}
			if _, err := p.Acquire(context.Background(), 1); err == nil {
				t.Error("Acquire after Close succeeded")
			}
		})
	}
}

// TestPoolConcurrentDialFailureDegrades: one of several concurrent dials
// failing stops the ramp: no new dial starts, the dials already in flight
// finish and their sessions join (the documented choice), a lost session
// is not replaced afterwards, and the distribution stays exact.
func TestPoolConcurrentDialFailureDegrades(t *testing.T) {
	const size = 8
	d := newSteppedDialer(1)
	events := &eventLog{}
	p := newTestPool(t, context.Background(), SFTPConfig{Dial: d.dial, OnEvent: events.add}, size)
	defer p.Close()
	p.ExpectLeases(2, 2)
	a, b := acquireAsync(p, 4), acquireAsync(p, 4)
	waitGated := func(n int) {
		t.Helper()
		waitFor(t, fmt.Sprintf("%d gated dials", n), func() bool {
			_, waiting, _, _ := d.counts()
			return waiting == n
		})
	}
	waitGated(DefaultDialConcurrency)
	d.step(t, p) // session joins; a fifth ramp dial replaces it in flight
	la, lb := recvLease(t, a), recvLease(t, b)
	waitGated(DefaultDialConcurrency)
	d.failures <- struct{}{}
	waitFor(t, "the failure", func() bool { return p.Stats().Failed == 1 })
	waitGated(DefaultDialConcurrency - 1)
	time.Sleep(20 * time.Millisecond)
	if started, _, _, _ := d.counts(); started != 2+DefaultDialConcurrency {
		t.Fatalf("dials started = %d, want %d (nothing after the failure)", started, 2+DefaultDialConcurrency)
	}
	// The dials in flight complete and join.
	for i := 0; i < DefaultDialConcurrency-1; i++ {
		d.step(t, p)
		assertDistribution(t, p)
	}
	const live = 1 + 1 + DefaultDialConcurrency - 1
	waitFor(t, "the ramp to end", func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return !p.dialing && len(p.live) == live
	})
	assertDistribution(t, p)
	assertDisjointCoverN(t, live, la, lb)
	// A loss after the failure is not replaced.
	victim := la.sessionIndexes()[0]
	killSession(t, p, victim)
	waitFor(t, "the loss", func() bool { return p.Stats().Lost == 1 })
	time.Sleep(20 * time.Millisecond)
	if started, _, _, _ := d.counts(); started != 2+DefaultDialConcurrency {
		t.Errorf("dials started after the loss = %d, want %d (no replacement once the ramp stopped)", started, 2+DefaultDialConcurrency)
	}
	if failed := events.find(EventDialFailed); len(failed) != 1 || !failed[0].Ramp {
		t.Errorf("dial failures = %+v, want one ramp dial", failed)
	}
	la.Release()
	lb.Release()
}

// assertDisjointCoverN: the leases hold disjoint session sets whose sizes
// differ by at most one and whose union has total sessions.
func assertDisjointCoverN(t *testing.T, total int, leases ...*Lease) {
	t.Helper()
	seen := map[int]bool{}
	lo, hi := total, 0
	for i, l := range leases {
		got := l.sessionIndexes()
		lo, hi = min(lo, len(got)), max(hi, len(got))
		for _, s := range got {
			if seen[s] {
				t.Errorf("session %d held twice (lease %d: %v)", s, i, got)
			}
			seen[s] = true
		}
	}
	if len(seen) != total || hi-lo > 1 {
		t.Errorf("leases cover %d sessions with sizes %d..%d, want %d split evenly", len(seen), lo, hi, total)
	}
}

// TestPoolDistributionSimultaneousArrivals: several sessions joining at
// the same moment are distributed exactly as if they had arrived one by
// one: no session idle while a file is below its share, no sharing, and an
// even, exclusive split at the end.
func TestPoolDistributionSimultaneousArrivals(t *testing.T) {
	for _, files := range []int{2, 3} {
		t.Run(fmt.Sprintf("files=%d", files), func(t *testing.T) {
			const size = 8
			d := newSteppedDialer(2)
			p := newTestPool(t, context.Background(), SFTPConfig{Dial: d.dial}, size)
			defer p.Close()
			p.ExpectLeases(files, files)
			if err := p.Warm(context.Background()); err != nil {
				t.Fatal(err)
			}
			waitFor(t, "two sessions", func() bool { return p.Stats().Established == 2 })
			var chs []<-chan *Lease
			for i := 0; i < files; i++ {
				chs = append(chs, acquireAsync(p, 4))
			}
			waitFor(t, "every file to ask", func() bool {
				p.mu.Lock()
				defer p.mu.Unlock()
				return len(p.fileLeasesLocked()) == files
			})
			for established := 2; established < size; {
				_, waiting, _, _ := d.counts()
				if waiting == 0 {
					time.Sleep(time.Millisecond)
					continue
				}
				// Release every waiting dial at once.
				for i := 0; i < waiting; i++ {
					d.tokens <- struct{}{}
				}
				established += waiting
				want := established
				waitFor(t, fmt.Sprintf("%d sessions", want), func() bool { return p.Stats().Established == want })
				assertDistribution(t, p)
			}
			var leases []*Lease
			for _, ch := range chs {
				leases = append(leases, recvLease(t, ch))
			}
			waitFor(t, "the ramp to end", func() bool {
				p.mu.Lock()
				defer p.mu.Unlock()
				return !p.dialing
			})
			assertDistribution(t, p)
			assertDisjointCoverN(t, size, leases...)
			for _, l := range leases {
				l.Release()
			}
		})
	}
}

// TestPoolConcurrentReplacements: several sessions lost at once are
// replaced concurrently, each replacement goes to the file that lost a
// session, and the pool never holds more than its size, counting dials in
// flight and lost sessions still being reaped.
func TestPoolConcurrentReplacements(t *testing.T) {
	const size = 8
	d := newSteppedDialer(64)
	counter := &sessionCounter{}
	p := newTestPool(t, context.Background(), SFTPConfig{Dial: d.dial, OnSession: counter.observe}, size)
	defer p.Close()
	p.ExpectLeases(2, 2)
	if err := p.Warm(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the full pool", func() bool { return p.Stats().Established == size })
	a, err := p.Acquire(context.Background(), 4)
	if err != nil {
		t.Fatal(err)
	}
	b, err := p.Acquire(context.Background(), 4)
	if err != nil {
		t.Fatal(err)
	}
	assertDisjointCover(t, 4, size, a, b)
	victims := append(a.sessionIndexes()[1:3:3], b.sessionIndexes()[3])
	for _, v := range victims {
		killSession(t, p, v)
	}
	waitFor(t, "the replacements", func() bool {
		st := p.Stats()
		return st.Lost == len(victims) && st.Live == size && st.Established == size+len(victims)
	})
	waitFor(t, "each file back at 4 sessions", func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return a.liveLocked() == 4 && b.liveLocked() == 4
	})
	assertDistribution(t, p)
	if st := p.Stats(); st.Peak > size {
		t.Errorf("peak sessions = %d, want at most %d", st.Peak, size)
	}
	if _, peak := counter.snapshot(); peak > size {
		t.Errorf("peak open sessions = %d, want at most %d", peak, size)
	}
	if started, _, _, _ := d.counts(); started != size+len(victims) {
		t.Errorf("dials = %d, want %d", started, size+len(victims))
	}
	a.Release()
	b.Release()
}

// TestPoolKeepsIdleSessionForExpectedLease: while ExpectLeases says another
// file is coming, a file that already has a session leaves an idle one for
// it, so the next file of the wave starts at once instead of waiting for
// the ramp; once it has arrived, later sessions are split as before.
// Without ExpectLeases the first file takes every idle session.
func TestPoolKeepsIdleSessionForExpectedLease(t *testing.T) {
	for _, expect := range []bool{true, false} {
		t.Run(fmt.Sprintf("ExpectLeases=%v", expect), func(t *testing.T) {
			const size = 8
			d := newSteppedDialer(2)
			p := newTestPool(t, context.Background(), SFTPConfig{Dial: d.dial}, size)
			defer p.Close()
			if expect {
				p.ExpectLeases(2, 2)
			}
			if err := p.Warm(context.Background()); err != nil {
				t.Fatal(err)
			}
			waitFor(t, "two sessions", func() bool { return p.Stats().Established == 2 })
			a, err := p.Acquire(context.Background(), 4)
			if err != nil {
				t.Fatal(err)
			}
			if !expect {
				if n := len(a.sessionIndexes()); n != 2 {
					t.Errorf("the only file holds %d sessions, want both live ones", n)
				}
				a.Release()
				return
			}
			if n := len(a.sessionIndexes()); n != 1 {
				t.Fatalf("first file holds %d sessions, want 1 (one kept for the expected file)", n)
			}
			assertDistribution(t, p)
			b, err := p.Acquire(context.Background(), 4)
			if err != nil {
				t.Fatal(err)
			}
			if n := len(b.sessionIndexes()); n != 1 {
				t.Fatalf("second file holds %d sessions at Acquire, want the kept one", n)
			}
			for established := 2; established < size; established++ {
				d.step(t, p)
				assertDistribution(t, p)
			}
			assertDisjointCover(t, 4, size, a, b)
			a.Release()
			b.Release()
		})
	}
}
