//go:build unix

package multistream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/pkg/sftp"
)

// steppedDialer is a Dial transport (in-process SFTP over net.Pipe) whose
// dials after the first free ones each wait for a token, so a test decides
// exactly when every session of a background ramp comes up. Dials from
// failFrom on fail, and a gated dial that receives a failure token fails.
// It tracks how many dials are in flight at once and how many connections
// are open (dialed and not yet cleaned up).
type steppedDialer struct {
	free     int
	failFrom int // 0: never
	tokens   chan struct{}
	failures chan struct{}

	mu             sync.Mutex
	n              int
	inFlight, peak int // dials in progress, and their maximum
	open           int // connections handed out and not yet cleaned up
	waiting        int // gated dials waiting for a token
}

func newSteppedDialer(free int) *steppedDialer {
	return &steppedDialer{free: free, tokens: make(chan struct{}, 64), failures: make(chan struct{}, 64)}
}

func (d *steppedDialer) dial(ctx context.Context) (io.ReadWriteCloser, func(), error) {
	d.mu.Lock()
	idx := d.n
	d.n++
	d.inFlight++
	d.peak = max(d.peak, d.inFlight)
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		d.inFlight--
		d.mu.Unlock()
	}()
	if d.failFrom > 0 && idx >= d.failFrom {
		return nil, nil, errors.New("stepped dialer: no more sessions")
	}
	if idx >= d.free {
		d.mu.Lock()
		d.waiting++
		d.mu.Unlock()
		var err error
		select {
		case <-d.tokens:
		case <-d.failures:
			err = errors.New("stepped dialer: dial refused")
		case <-ctx.Done():
			err = ctx.Err()
		}
		d.mu.Lock()
		d.waiting--
		d.mu.Unlock()
		if err != nil {
			return nil, nil, err
		}
	}
	c1, c2 := net.Pipe()
	srv, err := sftp.NewServer(c2)
	if err != nil {
		return nil, nil, err
	}
	go func() {
		_ = srv.Serve()
		_ = c2.Close()
	}()
	d.mu.Lock()
	d.open++
	d.mu.Unlock()
	var once sync.Once
	return c1, func() {
		once.Do(func() {
			_ = c1.Close()
			d.mu.Lock()
			d.open--
			d.mu.Unlock()
		})
	}, nil
}

// counts returns the dials started, the dials waiting at the gate, the peak
// of dials in flight at once, and the open connections.
func (d *steppedDialer) counts() (started, waiting, peak, open int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.n, d.waiting, d.peak, d.open
}

// killSession ends the pool's session idx by closing its connection, like
// an ssh process dying. Dials can complete out of order, so the pool's
// session index, not the dial order, names the victim.
func killSession(t *testing.T, p *SessionPool, idx int) {
	t.Helper()
	p.mu.Lock()
	var victim *poolSession
	for _, s := range p.sessions {
		if s.index == idx {
			victim = s
		}
	}
	p.mu.Unlock()
	if victim == nil {
		t.Fatalf("no session %d", idx)
	}
	victim.sess.closeRx()
}

// step lets one more gated dial complete and waits until the pool has
// established it.
func (d *steppedDialer) step(t *testing.T, p *SessionPool) {
	t.Helper()
	want := p.Stats().Established + 1
	d.tokens <- struct{}{}
	waitFor(t, fmt.Sprintf("session %d", want-1), func() bool { return p.Stats().Established >= want })
}

// acquireAsync starts Acquire in the background.
func acquireAsync(p *SessionPool, want int) <-chan *Lease {
	ch := make(chan *Lease, 1)
	go func() {
		l, err := p.Acquire(context.Background(), want)
		if err != nil {
			l = nil
		}
		ch <- l
	}()
	return ch
}

func recvLease(t *testing.T, ch <-chan *Lease) *Lease {
	t.Helper()
	select {
	case l := <-ch:
		if l == nil {
			t.Fatal("Acquire failed")
		}
		return l
	case <-time.After(20 * time.Second):
		t.Fatal("Acquire did not return")
	}
	return nil
}

// assertDistribution checks the pool's assignment invariants:
//   - no session is idle while an active file lease is below its share,
//     except the one idle session kept for each lease ExpectLeases still
//     expects;
//   - no session is shared while the leases' wants fit the live sessions.
func assertDistribution(t *testing.T, p *SessionPool) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	files := p.fileLeasesLocked()
	shares := p.sharesLocked(files)
	totalWant := 0
	for _, l := range files {
		totalWant += l.want
	}
	idle := 0
	for _, s := range p.live {
		if s.users == 0 {
			idle++
		}
	}
	if idle <= p.expectedLeasesLocked(len(files)) {
		idle = 0 // every idle session is kept for an expected lease
	}
	for _, s := range p.live {
		if s.users == 0 && idle > 0 {
			for i, l := range files {
				if have := l.liveLocked(); have < shares[i] {
					t.Errorf("session %d idle while lease %d holds %d of its share %d", s.index, l.seq, have, shares[i])
				}
			}
		}
		if s.users > 1 && totalWant <= len(p.live) {
			t.Errorf("session %d shared by %d leases although %d wanted sessions fit %d live ones", s.index, s.users, totalWant, len(p.live))
		}
	}
}

func sortedIndexes(l *Lease) []int {
	out := l.sessionIndexes()
	sort.Ints(out)
	return out
}

// assertDisjointCover: the leases hold disjoint session sets of the wanted
// size whose union is 0..total-1.
func assertDisjointCover(t *testing.T, want, total int, leases ...*Lease) {
	t.Helper()
	all := make([]int, total)
	for s := range all {
		all[s] = s
	}
	assertDisjointCoverOf(t, want, all, leases...)
}

// liveIndexes returns the sorted indexes of the pool's live sessions.
func liveIndexes(p *SessionPool) []int {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]int, 0, len(p.live))
	for _, s := range p.live {
		out = append(out, s.index)
	}
	sort.Ints(out)
	return out
}

// assertDisjointCoverOf: the leases hold disjoint session sets of the
// wanted size whose union is exactly sessions.
func assertDisjointCoverOf(t *testing.T, want int, sessions []int, leases ...*Lease) {
	t.Helper()
	seen := map[int]int{}
	for i, l := range leases {
		got := l.sessionIndexes()
		if len(got) != want {
			t.Errorf("lease %d sessions = %v, want %d", i, sortedIndexes(l), want)
		}
		for _, s := range got {
			if prev, dup := seen[s]; dup {
				t.Errorf("session %d held by leases %d and %d; sessions must be exclusive", s, prev, i)
			}
			seen[s] = i
		}
	}
	for _, s := range sessions {
		if _, ok := seen[s]; !ok {
			t.Errorf("session %d is not used by any lease", s)
		}
		delete(seen, s)
	}
	for s := range seen {
		t.Errorf("session %d is held by a lease but is not one of %v", s, sessions)
	}
}

// TestPoolDistributionFirstWaveDuringRamp reproduces the review scenario:
// two files acquire together while only two sessions are up, and the other
// six come up one by one. Every late session goes to the file furthest below
// its share, no session is idle while a file is below its share, and the
// files end on 4 exclusive sessions each (not [0 1 2 4] and [0 1 3 5] with
// sessions 6 and 7 idle).
func TestPoolDistributionFirstWaveDuringRamp(t *testing.T) {
	d := newSteppedDialer(2)
	p := newTestPool(t, context.Background(), SFTPConfig{Dial: d.dial}, 8)
	defer p.Close()
	p.ExpectLeases(2, 2)
	if err := p.Warm(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "two sessions", func() bool { return p.Stats().Established == 2 })
	a, b := acquireAsync(p, 4), acquireAsync(p, 4)
	waitFor(t, "both files to ask", func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return len(p.fileLeasesLocked()) == 2
	})
	// The file that came second waits for an idle session instead of
	// sharing a busy one: the pool is still ramping.
	p.mu.Lock()
	for _, s := range p.live {
		if s.users != 1 {
			t.Errorf("session %d has %d users before the third session is up, want 1", s.index, s.users)
		}
	}
	p.mu.Unlock()
	d.step(t, p)
	la, lb := recvLease(t, a), recvLease(t, b)
	assertDistribution(t, p)
	for i := 3; i < 8; i++ {
		d.step(t, p)
		assertDistribution(t, p)
	}
	assertDisjointCover(t, 4, 8, la, lb)
	la.Release()
	lb.Release()
}

// TestPoolDistributionFullPoolExclusive: with N files × S streams and a
// pool of N×S sessions that is already up (eager dialing, or a finished
// ramp), each file gets S exclusive sessions immediately.
func TestPoolDistributionFullPoolExclusive(t *testing.T) {
	for _, expect := range []bool{false, true} {
		t.Run(fmt.Sprintf("ExpectLeases=%v", expect), func(t *testing.T) {
			const files, streams = 3, 4
			d := newSteppedDialer(files * streams)
			p := newTestPool(t, context.Background(), SFTPConfig{Dial: d.dial}, files*streams)
			defer p.Close()
			if expect {
				p.ExpectLeases(files, files)
			}
			if err := p.Warm(context.Background()); err != nil {
				t.Fatal(err)
			}
			waitFor(t, "the full pool", func() bool { return p.Stats().Established == files*streams })
			var leases []*Lease
			for i := 0; i < files; i++ {
				l, err := p.Acquire(context.Background(), streams)
				if err != nil {
					t.Fatal(err)
				}
				if n := len(l.sessionIndexes()); n != streams {
					t.Errorf("file %d got %d sessions at Acquire, want %d", i, n, streams)
				}
				leases = append(leases, l)
			}
			assertDistribution(t, p)
			assertDisjointCover(t, streams, files*streams, leases...)
			for _, l := range leases {
				l.Release()
			}
		})
	}
}

// TestPoolDistributionEagerExclusive pins the eager (prompting) ramp's
// distribution: with the BatchMode probe (session 1) rejected, sessions 0
// and 2..8 are dialed in the foreground, and 2 files × 4 streams get 4
// exclusive sessions each that together cover all 8 live sessions. That
// holds both when the files acquire after Warm and when they ask while the
// eager sessions are still arriving: eager mode grants no file lease until
// every session is up, so no file can be handed a partial pool.
func TestPoolDistributionEagerExclusive(t *testing.T) {
	const files, streams = 2, 4
	wantLive := []int{0, 2, 3, 4, 5, 6, 7, 8}
	for _, expect := range []bool{false, true} {
		t.Run(fmt.Sprintf("AfterWarm/ExpectLeases=%v", expect), func(t *testing.T) {
			dir := t.TempDir()
			p := newTestPool(t, context.Background(), helperConfig(t, dir, envRejectBatch+"=1"), files*streams)
			defer p.Close()
			if expect {
				p.ExpectLeases(files, files)
			}
			if err := p.Warm(context.Background()); err != nil {
				t.Fatal(err)
			}
			if got := liveIndexes(p); fmt.Sprint(got) != fmt.Sprint(wantLive) {
				t.Fatalf("live sessions after eager Warm = %v, want %v", got, wantLive)
			}
			var leases []*Lease
			for i := 0; i < files; i++ {
				l, err := p.Acquire(context.Background(), streams)
				if err != nil {
					t.Fatal(err)
				}
				if got := sortedIndexes(l); len(got) != streams {
					t.Errorf("file %d got sessions %v at Acquire, want %d", i, got, streams)
				}
				leases = append(leases, l)
			}
			assertDistribution(t, p)
			assertDisjointCoverOf(t, streams, wantLive, leases...)
			for _, l := range leases {
				l.Release()
			}
		})
		t.Run(fmt.Sprintf("WhileArriving/ExpectLeases=%v", expect), func(t *testing.T) {
			dir := t.TempDir()
			gate := filepath.Join(t.TempDir(), "gate")
			// sftp-count: session 0 is 1, the rejected probe is not
			// counted, sessions 2 and 3 are 2 and 3; session 4 (and every
			// later one) waits for the gate.
			cfg := helperConfig(t, dir, envRejectBatch+"=1", envGateFrom+"=4", envGate+"="+gate)
			p := newTestPool(t, context.Background(), cfg, files*streams)
			defer p.Close()
			if expect {
				p.ExpectLeases(files, files)
			}
			a, b := acquireAsync(p, streams), acquireAsync(p, streams)
			waitFor(t, "sessions 0, 2, and 3", func() bool { return p.Stats().Established == 3 })
			waitFor(t, "session 4 to wait at the gate", func() bool {
				data, err := os.ReadFile(filepath.Join(dir, "sftp-count"))
				return err == nil && strings.TrimSpace(string(data)) == "4"
			})
			// Sessions are still arriving: no file lease exists yet, so
			// none can be granted a partial pool.
			p.mu.Lock()
			if n := len(p.fileLeasesLocked()); n != 0 || p.ready {
				t.Errorf("eager pool has %d file leases (ready=%v) while sessions are still arriving, want none", n, p.ready)
			}
			p.mu.Unlock()
			select {
			case <-a:
				t.Fatal("Acquire returned before the eager ramp finished")
			case <-b:
				t.Fatal("Acquire returned before the eager ramp finished")
			default:
			}
			if err := os.WriteFile(gate, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			la, lb := recvLease(t, a), recvLease(t, b)
			if got := liveIndexes(p); fmt.Sprint(got) != fmt.Sprint(wantLive) {
				t.Fatalf("live sessions after the eager ramp = %v, want %v", got, wantLive)
			}
			assertDistribution(t, p)
			assertDisjointCoverOf(t, streams, wantLive, la, lb)
			la.Release()
			lb.Release()
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
			argvs := sftpArgvs(t, dir)
			if len(argvs) != files*streams+1 {
				t.Fatalf("sftp dials = %d, want %d (first, probe, 7 eager)", len(argvs), files*streams+1)
			}
			for i, argv := range argvs {
				if got, want := argvHasBatchMode(argv), i == 1; got != want {
					t.Errorf("dial %d BatchMode = %v, want %v", i, got, want)
				}
			}
		})
	}
}

// TestPoolDistributionFreedSessionsReassigned: a finished file's sessions
// go to the next file when one is still expected, and to the running files
// below their share (mid-copy, through Follow) when none is.
func TestPoolDistributionFreedSessionsReassigned(t *testing.T) {
	// 3 files at once wanting 4 each from 6 sessions: a share of 2 each.
	d := newSteppedDialer(6)
	p := newTestPool(t, context.Background(), SFTPConfig{Dial: d.dial}, 6)
	defer p.Close()
	p.ExpectLeases(4, 3)
	if err := p.Warm(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the full pool", func() bool { return p.Stats().Established == 6 })
	var leases []*Lease
	for i := 0; i < 3; i++ {
		l, err := p.Acquire(context.Background(), 4)
		if err != nil {
			t.Fatal(err)
		}
		leases = append(leases, l)
	}
	assertDisjointCover(t, 2, 6, leases...)

	// A fourth file is still coming: the freed sessions wait for it rather
	// than joining running files, and it gets them exclusively.
	freed := sortedIndexes(leases[0])
	leases[0].Release()
	for _, l := range leases[1:] {
		if n := len(l.sessionIndexes()); n != 2 {
			t.Errorf("running lease grew to %d sessions while a file is still expected", n)
		}
	}
	l4, err := p.Acquire(context.Background(), 4)
	if err != nil {
		t.Fatal(err)
	}
	if got := sortedIndexes(l4); fmt.Sprint(got) != fmt.Sprint(freed) {
		t.Errorf("next file got sessions %v, want the freed %v", got, freed)
	}
	assertDistribution(t, p)

	// No file is expected any more: freed sessions join the running files
	// below their share, which pick them up mid-copy.
	var mu sync.Mutex
	joined := map[int][]int{}
	var stops []func()
	for i, l := range []*Lease{leases[2], l4} {
		i := i
		stops = append(stops, l.Follow(func(session int, c *sftp.Client) {
			if _, err := c.Stat("/"); err != nil {
				t.Errorf("joined session %d unusable: %v", session, err)
			}
			mu.Lock()
			joined[i] = append(joined[i], session)
			mu.Unlock()
		}))
	}
	freed = sortedIndexes(leases[1])
	leases[1].Release()
	waitFor(t, "the freed sessions to join", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(joined[0]) == 2 && len(joined[1]) == 2 // primary excluded: 1 old + 1 new
	})
	for _, stop := range stops {
		stop()
	}
	assertDistribution(t, p)
	for _, l := range []*Lease{leases[2], l4} {
		if n := len(l.sessionIndexes()); n != 3 {
			t.Errorf("running lease holds %d sessions, want 3 (its share of 6 over 2 files)", n)
		}
	}
	got := append(leases[2].sessionIndexes()[2:], l4.sessionIndexes()[2:]...)
	sort.Ints(got)
	if fmt.Sprint(got) != fmt.Sprint(freed) {
		t.Errorf("sessions added mid-copy = %v, want the freed %v", got, freed)
	}
	leases[2].Release()
	l4.Release()
}

// TestPoolDistributionSharesOnlyWhenOversubscribed: with the ramp stopped
// at 2 live sessions, two single-session files get one each, exclusively;
// a third file shares, because 3 files × 1 stream exceed the 2 sessions.
func TestPoolDistributionSharesOnlyWhenOversubscribed(t *testing.T) {
	d := newSteppedDialer(8)
	d.failFrom = 2
	p := newTestPool(t, context.Background(), SFTPConfig{Dial: d.dial}, 4)
	defer p.Close()
	if err := p.Warm(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the ramp to stop", func() bool {
		st := p.Stats()
		p.mu.Lock()
		defer p.mu.Unlock()
		// Both ramp dials run at once and both fail.
		return st.Established == 2 && st.Failed == 2 && !p.dialing
	})
	l1, err := p.Acquire(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	l2, err := p.Acquire(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if l1.PrimaryIndex() == l2.PrimaryIndex() {
		t.Fatalf("two files share session %d while another is idle", l1.PrimaryIndex())
	}
	assertDistribution(t, p)
	l3, err := p.Acquire(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if s := l3.PrimaryIndex(); s != l1.PrimaryIndex() && s != l2.PrimaryIndex() {
		t.Errorf("third file got session %d, want one of the two live ones", s)
	}
	for _, l := range []*Lease{l1, l2, l3} {
		l.Release()
	}
}

// TestPoolDistributionLostSessionHitsOneFile: sessions are exclusive, so a
// lost session belongs to exactly one file, and its background replacement
// goes back to that file (the one now below its share).
func TestPoolDistributionLostSessionHitsOneFile(t *testing.T) {
	d := newSteppedDialer(5)
	p := newTestPool(t, context.Background(), SFTPConfig{Dial: d.dial}, 4)
	defer p.Close()
	p.ExpectLeases(2, 2)
	if err := p.Warm(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the full pool", func() bool { return p.Stats().Established == 4 })
	a, err := p.Acquire(context.Background(), 2)
	if err != nil {
		t.Fatal(err)
	}
	b, err := p.Acquire(context.Background(), 2)
	if err != nil {
		t.Fatal(err)
	}
	assertDisjointCover(t, 2, 4, a, b)
	victim := a.sessionIndexes()[1]
	killSession(t, p, victim)
	waitFor(t, "the replacement", func() bool { return p.Stats().Lost == 1 && p.Stats().Live == 4 })
	waitFor(t, "the replacement to reach the file that lost a session", func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return a.liveLocked() == 2
	})
	if got := sortedIndexes(b); len(got) != 2 {
		t.Errorf("the other file's sessions changed to %v", got)
	}
	for _, s := range b.sessionIndexes() {
		if s == victim {
			t.Errorf("the other file held the lost session %d", victim)
		}
	}
	a.Release()
	b.Release()
}

// TestSessionPoolAcquireFirstDialsOneSession: a routing decision needs only
// the first session: no probe and no ramp, even for a password user (the
// probe would be rejected), so a stage routed elsewhere costs one login.
func TestSessionPoolAcquireFirstDialsOneSession(t *testing.T) {
	for _, reject := range []bool{false, true} {
		t.Run(fmt.Sprintf("rejectBatch=%v", reject), func(t *testing.T) {
			dir := t.TempDir()
			var extra []string
			if reject {
				extra = append(extra, envRejectBatch+"=1")
			}
			cfg := helperConfig(t, dir, extra...)
			p := newTestPool(t, context.Background(), cfg, 8)
			l, err := p.AcquireFirst(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := l.Primary().Stat("/"); err != nil {
				t.Fatal(err)
			}
			l.Release()
			// Nothing else may be dialed until Warm or Acquire asks.
			time.Sleep(100 * time.Millisecond)
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
			argvs := sftpArgvs(t, dir)
			if len(argvs) != 1 || argvHasBatchMode(argvs[0]) {
				t.Errorf("sftp dials = %q, want exactly the first, interactive one", argvs)
			}
			assertAllDead(t, dir, 1)
		})
	}
}

// TestSessionPoolEagerFreshAttemptRedialsOnlyFirst: after every session of
// an eager (prompting) pool is lost, a new attempt dials only its first
// session, so a password user is asked once, not once per session again.
func TestSessionPoolEagerFreshAttemptRedialsOnlyFirst(t *testing.T) {
	dir := t.TempDir()
	cfg := helperConfig(t, dir, envRejectBatch+"=1")
	p := newTestPool(t, context.Background(), cfg, 3)
	defer p.Close()
	if err := p.Warm(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st := p.Stats(); st.Established != 3 {
		t.Fatalf("established after eager Warm = %d, want 3", st.Established)
	}
	for _, pid := range poolPids(t, dir) {
		_ = syscall.Kill(pid, syscall.SIGKILL)
	}
	waitFor(t, "every session to be lost", func() bool { return p.Stats().Live == 0 && p.Stats().Lost == 3 })
	l, err := p.Acquire(context.Background(), 3)
	if err != nil {
		t.Fatal(err)
	}
	if got := l.sessionIndexes(); len(got) != 1 {
		t.Errorf("lease after the fresh attempt = %v, want only the redialed first session", got)
	}
	l.Release()
	argvs := sftpArgvs(t, dir)
	if len(argvs) != 5 {
		t.Fatalf("sftp dials = %d, want 5 (first, probe, 2 eager, 1 fresh)", len(argvs))
	}
	if argvHasBatchMode(argvs[4]) {
		t.Errorf("fresh eager dial %q carries BatchMode; nothing proved ssh needs no input", argvs[4])
	}
}

// withDialGrace shortens the BatchMode dial deadline for one test.
func withDialGrace(t *testing.T, d time.Duration) {
	t.Helper()
	old := nonInteractiveDialGrace
	nonInteractiveDialGrace = d
	t.Cleanup(func() { nonInteractiveDialGrace = old })
}

// TestSessionPoolProbeTimeoutSelectsEager: OpenSSH under BatchMode waits
// silently for a security-key touch. A probe that does not finish within
// its deadline is aborted and reaped, and the pool falls back to the eager
// (prompting, foreground) ramp instead of hanging.
func TestSessionPoolProbeTimeoutSelectsEager(t *testing.T) {
	withDialGrace(t, 200*time.Millisecond)
	dir := t.TempDir()
	cfg := helperConfig(t, dir, envHangBatch+"=1")
	events := &eventLog{}
	cfg.OnEvent = events.add
	p := newTestPool(t, context.Background(), cfg, 3)
	l, err := p.Acquire(context.Background(), 3)
	if err != nil {
		t.Fatal(err)
	}
	if got := l.sessionIndexes(); len(got) != 3 {
		t.Errorf("lease = %v, want 3 sessions from the eager ramp", got)
	}
	l.Release()
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	failed := events.find(EventDialFailed)
	if len(failed) != 1 || !failed[0].Probe || !errors.Is(failed[0].Err, ErrDialTimeout) {
		t.Fatalf("dial failures = %+v, want the timed-out probe", failed)
	}
	argvs := sftpArgvs(t, dir)
	if len(argvs) != 4 {
		t.Fatalf("sftp dials = %d, want 4", len(argvs))
	}
	for i, a := range argvs {
		if got, want := argvHasBatchMode(a), i == 1; got != want {
			t.Errorf("dial %d BatchMode = %v, want %v", i, got, want)
		}
	}
	assertAllDead(t, dir, 4)
}

// TestSessionPoolRampDialTimeoutStopsRamp: background (BatchMode) dials
// that hang are aborted at their deadline (each its own) and stop the ramp;
// the lease keeps working on the sessions it has. With two concurrent
// dials and room for a third session, nothing is dialed after the
// timeouts.
func TestSessionPoolRampDialTimeoutStopsRamp(t *testing.T) {
	withDialGrace(t, 200*time.Millisecond)
	dir := t.TempDir()
	never := filepath.Join(t.TempDir(), "never")
	cfg := helperConfig(t, dir, envGateFrom+"=3", envGate+"="+never)
	cfg.DialConcurrency = 2
	events := &eventLog{}
	cfg.OnEvent = events.add
	p := newTestPool(t, context.Background(), cfg, 5)
	l, err := p.Acquire(context.Background(), 5)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the ramp dials to time out", func() bool { return len(events.find(EventDialFailed)) == 2 })
	for _, ev := range events.find(EventDialFailed) {
		if !ev.Ramp || !errors.Is(ev.Err, ErrDialTimeout) {
			t.Errorf("dial failure = %+v, want a timed-out ramp dial", ev)
		}
	}
	if _, err := l.Primary().Stat("/"); err != nil {
		t.Fatal(err)
	}
	l.Release()
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if n := len(sftpArgvs(t, dir)); n != 4 {
		t.Errorf("sftp dials = %d, want 4 (no dial after the timeouts)", n)
	}
	if st := p.Stats(); st.Established != 2 {
		t.Errorf("established = %d, want 2", st.Established)
	}
	assertAllDead(t, dir, 4)
}

// TestRampUpNotSlowerThanEager is throughput-shaped: two files × 4 streams
// over a pool of 8 sessions, where every login costs 100 ms and every
// session moves at most 1 MiB/s. With progressive ramp-up both files must
// end up with 4 exclusive sessions each, exactly like eager up-front
// dialing, and the stage must not be slower than eager dialing (it should
// be faster, because data flows while sessions come up).
//
// Distribution is read from the pool (the sessions assigned to each lease
// when its copy ends), not from the sessions that carried data. A session
// assigned to a file joins through Lease.Follow, one handle at a time, and
// the helper's rate limit lets a session that sat idle since its login
// burst its unused budget: in eager mode sessions 0, 2, and 3 log in
// hundreds of milliseconds before data flows, so file 0 can write all its
// chunks before session 4's handle opens. That is a correct outcome (the
// session was assigned and joined; there was no chunk left for it), so the
// data-carrying sessions are only checked to be a subset of the assigned
// ones.
func TestRampUpNotSlowerThanEager(t *testing.T) {
	if testing.Short() {
		t.Skip("timing-shaped test")
	}
	const (
		files, streams = 2, 4
		size           = 2 << 20
		chunk          = 128 << 10
	)
	// fileSessions is one file's view of the pool when its copy ended.
	type fileSessions struct {
		assigned, used []int
		live           int // live sessions in the pool at that moment
	}
	env := newTransferEnv(t, size, chunk)
	run := func(t *testing.T, extra ...string) (time.Duration, []fileSessions) {
		t.Helper()
		dir := t.TempDir()
		knobs := append([]string{envRealServer + "=1", envDialDelayMS + "=100", fmt.Sprintf("%s=%d", envRateBps, 1<<20)}, extra...)
		cfg := helperConfig(t, dir, knobs...)
		began := time.Now()
		p := newTestPool(t, context.Background(), cfg, files*streams)
		p.ExpectLeases(files, files)
		if err := p.Warm(context.Background()); err != nil {
			t.Fatal(err)
		}
		seen := make([]fileSessions, files)
		var wg sync.WaitGroup
		errs := make(chan error, files)
		for i := 0; i < files; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				opts := env.opts
				opts.SFTP, opts.Pool = cfg, p
				opts.Streams, opts.Workers = streams, streams
				opts.CheckpointPath = filepath.Join(t.TempDir(), "ckpt")
				opts.observeUsed = func(s []int) { seen[i].used = s }
				opts.observeLease = func(l *Lease) {
					// The lease is still held: the pool's invariants
					// apply to it and to the other file's lease.
					assertDistribution(t, p)
					seen[i].assigned = sortedIndexes(l)
					seen[i].live = p.Stats().Live
				}
				final := path.Join(env.remoteDir, fmt.Sprintf("%s-%d.bin", filepath.Base(dir), i))
				if _, err := Transfer(context.Background(), env.sourceAbs, env.sourceRel, final, opts); err != nil {
					errs <- err
				}
			}(i)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("Transfer: %v", err)
		}
		elapsed := time.Since(began)
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		return elapsed, seen
	}
	checkSessions := func(t *testing.T, mode string, seen []fileSessions) {
		t.Helper()
		owner := map[int]int{}
		for i, f := range seen {
			// A file whose copy ends while the pool is full holds its whole
			// share (4 of 8 over 2 files, and 4 once it is the only file).
			// Under heavy load a progressive file can finish before the
			// ramp is done; it then holds fewer, never more.
			if f.live == files*streams && len(f.assigned) != streams {
				t.Errorf("%s: file %d was assigned sessions %v with the pool full, want %d", mode, i, f.assigned, streams)
			}
			if len(f.assigned) == 0 || len(f.assigned) > streams {
				t.Errorf("%s: file %d was assigned sessions %v, want 1..%d", mode, i, f.assigned, streams)
			}
			for _, s := range f.assigned {
				if prev, dup := owner[s]; dup {
					t.Errorf("%s: session %d assigned to files %d and %d; sessions must be exclusive", mode, s, prev, i)
				}
				owner[s] = i
			}
			if len(f.used) == 0 {
				t.Errorf("%s: file %d carried data on no session", mode, i)
			}
			for _, s := range f.used {
				if !slices.Contains(f.assigned, s) {
					t.Errorf("%s: file %d wrote through session %d, which was not assigned to it (%v)", mode, i, s, f.assigned)
				}
			}
		}
	}
	// One wall-clock sample per mode is at the mercy of a noisy CI host
	// (a single slow sample failed the 10% bound on ubuntu-latest). The
	// distribution is checked on every round; the timing bound compares
	// the fastest run of each mode, the usual noise-robust estimate, and
	// takes up to three rounds to be met.
	var eager, progressive time.Duration
	for round := 1; round <= 3; round++ {
		e, eagerSeen := run(t, envRejectBatch+"=1")
		pr, progSeen := run(t)
		t.Logf("round %d, 2 files × 4 streams, 100 ms logins, 1 MiB/s per session: eager %v (assigned/used %v), progressive %v (assigned/used %v)",
			round, e, eagerSeen, pr, progSeen)
		// The eager ramp dials every session before the first lease, so
		// the pool is always full when a file ends.
		for i, f := range eagerSeen {
			if f.live != files*streams {
				t.Errorf("eager: %d live sessions when file %d ended, want %d", f.live, i, files*streams)
			}
		}
		checkSessions(t, "eager", eagerSeen)
		checkSessions(t, "progressive", progSeen)
		if t.Failed() {
			return
		}
		if eager == 0 || e < eager {
			eager = e
		}
		if progressive == 0 || pr < progressive {
			progressive = pr
		}
		if progressive <= eager+eager/10 {
			break
		}
	}
	if limit := eager + eager/10; progressive > limit {
		t.Errorf("progressive ramp-up took %v at best, eager dialing %v at best; want at most %v", progressive, eager, limit)
	}
	if _, err := os.Stat(env.remoteDir); err != nil {
		t.Fatal(err)
	}
}
