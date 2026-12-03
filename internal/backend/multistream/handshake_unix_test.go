//go:build unix

package multistream

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/pkg/sftp"
)

// withFirstBatchDialGrace shortens the session-0 BatchMode deadline of
// NoPrompt pools for one test.
func withFirstBatchDialGrace(t *testing.T, d time.Duration) {
	t.Helper()
	old := firstBatchDialGrace
	firstBatchDialGrace = d
	t.Cleanup(func() { firstBatchDialGrace = old })
}

// TestNoPromptSessionZeroTimesOut: session 0 of a NoPrompt pool is dialed
// with BatchMode, where OpenSSH waits silently for a security-key touch.
// It gets a deadline too, so the wait ends with ErrDialTimeout (and the
// process is reaped) instead of stalling the stage; a pool that may prompt
// still dials its session 0 without one.
func TestNoPromptSessionZeroTimesOut(t *testing.T) {
	withFirstBatchDialGrace(t, 200*time.Millisecond)
	dir := t.TempDir()
	events := &eventLog{}
	cfg := helperConfig(t, dir, envHangBatch+"=1")
	cfg.NoPrompt = true
	cfg.OnEvent = events.add
	p := newTestPool(t, context.Background(), cfg, 3)
	began := time.Now()
	err := p.Warm(context.Background())
	if !errors.Is(err, ErrDialTimeout) {
		t.Fatalf("Warm = %v, want ErrDialTimeout", err)
	}
	if elapsed := time.Since(began); elapsed > 5*time.Second {
		t.Errorf("Warm took %v, want about the 200ms deadline", elapsed)
	}
	failed := events.find(EventDialFailed)
	if len(failed) != 1 || failed[0].Session != 0 || !failed[0].BatchMode || failed[0].Ramp || failed[0].Probe {
		t.Fatalf("dial failures = %+v, want session 0's BatchMode dial", failed)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	assertAllDead(t, dir, 1)

	// Without NoPrompt, session 0 may prompt and has no deadline: the same
	// configuration (whose only hanging logins are BatchMode ones) works.
	dir = t.TempDir()
	cfg = helperConfig(t, dir, envHangBatch+"=1")
	q := newTestPool(t, context.Background(), cfg, 1)
	if err := q.Warm(context.Background()); err != nil {
		t.Fatalf("Warm of a prompting pool = %v", err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
}

// testLoginLimit is a counting login limiter that records its peak.
type testLoginLimit struct {
	slots chan struct{}

	mu                    sync.Mutex
	calls, inFlight, peak int
}

func (l *testLoginLimit) handshake(ctx context.Context) (func(), error) {
	select {
	case l.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	l.mu.Lock()
	l.calls++
	l.inFlight++
	l.peak = max(l.peak, l.inFlight)
	l.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			l.inFlight--
			l.mu.Unlock()
			<-l.slots
		})
	}, nil
}

// TestPoolDialsUnderHandshakeLimit: two NoPrompt pools of 4 sessions, each
// allowed 4 concurrent dials, share one handshake limiter of 2. Every dial
// takes and returns one slot, and at no time are more than 2 logins in
// progress across both pools, although each pool alone would have dialed 4
// at once. Helper logins (WithClients) go through the same limiter.
func TestPoolDialsUnderHandshakeLimit(t *testing.T) {
	limit := &testLoginLimit{slots: make(chan struct{}, 2)}
	var pools []*SessionPool
	var dirs []string
	for i := 0; i < 2; i++ {
		dir := t.TempDir()
		dirs = append(dirs, dir)
		cfg := helperConfig(t, dir, envDialDelayMS+"=150")
		cfg.NoPrompt = true
		cfg.Handshake = limit.handshake
		pools = append(pools, newTestPool(t, context.Background(), cfg, 4))
	}
	var wg sync.WaitGroup
	for _, p := range pools {
		wg.Add(1)
		go func(p *SessionPool) {
			defer wg.Done()
			l, err := p.Acquire(context.Background(), 4)
			if err != nil {
				t.Error(err)
				return
			}
			waitFor(t, "the pool to fill", func() bool { return p.Stats().Live == 4 })
			l.Release()
		}(p)
	}
	wg.Wait()
	for _, p := range pools {
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
	}
	limit.mu.Lock()
	calls, inFlight, peak := limit.calls, limit.inFlight, limit.peak
	limit.mu.Unlock()
	if calls != 8 || inFlight != 0 || peak != 2 {
		t.Errorf("handshakes: %d taken, %d still held, peak %d; want 8, 0, 2", calls, inFlight, peak)
	}

	cfg := helperConfig(t, dirs[0], envDialDelayMS+"=10")
	cfg.Handshake = limit.handshake
	if err := cfg.WithClient(context.Background(), func(c *sftp.Client) error { _, err := c.Getwd(); return err }); err != nil {
		t.Fatal(err)
	}
	limit.mu.Lock()
	calls, inFlight = limit.calls, limit.inFlight
	limit.mu.Unlock()
	if calls != 9 || inFlight != 0 {
		t.Errorf("WithClient handshakes: %d taken, %d held; want 9, 0", calls, inFlight)
	}
	for _, dir := range dirs {
		assertAllDead(t, dir, 4)
	}
}

// TestRemoveOwnTemp: only CatSync's own temp of a final path, a regular
// file in the same directory, is removed; a missing temp is success, and
// the final path, foreign names, and non-regular entries are refused.
func TestRemoveOwnTemp(t *testing.T) {
	dir := t.TempDir()
	final := filepath.Join(dir, "a.bin")
	own := filepath.Join(dir, ".catsync-tmp-a.bin-0123456789abcdef01234567")
	for _, tc := range []struct {
		final, temp string
		want        bool
	}{
		{final, own, true},
		{final, final, false},
		{final, filepath.Join(dir, ".catsync-tmp-a.bin-0123"), false},
		{final, filepath.Join(dir, ".catsync-tmp-b.bin-0123456789abcdef01234567"), false},
		{final, filepath.Join(dir, ".catsync-tmp-a.bin-0123456789ABCDEF01234567"), false},
		{final, filepath.Join(dir, "sub", ".catsync-tmp-a.bin-0123456789abcdef01234567"), false},
		{"/data/a.bin", "/data/../data/.catsync-tmp-a.bin-0123456789abcdef01234567", false},
	} {
		if got := IsOwnLocalTemp(tc.final, tc.temp); got != tc.want {
			t.Errorf("IsOwnLocalTemp(%q, %q) = %v, want %v", tc.final, tc.temp, got, tc.want)
		}
		if got := IsOwnRemoteTemp(tc.final, tc.temp); got != tc.want {
			t.Errorf("IsOwnRemoteTemp(%q, %q) = %v, want %v", tc.final, tc.temp, got, tc.want)
		}
	}
	if err := os.WriteFile(final, []byte("final"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := RemoveOwnLocalTemp(final, own); err != nil {
		t.Fatalf("missing own temp: %v", err)
	}
	if err := os.WriteFile(own, []byte("temp"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := RemoveOwnLocalTemp(final, own); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(own); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("own temp still there: %v", err)
	}
	if err := RemoveOwnLocalTemp(final, final); !errors.Is(err, ErrNotOwnTemp) {
		t.Errorf("RemoveOwnLocalTemp(final, final) = %v, want ErrNotOwnTemp", err)
	}
	if err := os.Mkdir(own, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := RemoveOwnLocalTemp(final, own); !errors.Is(err, ErrNotOwnTemp) {
		t.Errorf("own name that is a directory: %v, want ErrNotOwnTemp", err)
	}
	if _, err := os.Stat(final); err != nil {
		t.Errorf("final touched: %v", err)
	}

	// Over SFTP, through the same rules.
	rdir := t.TempDir()
	rfinal := filepath.Join(rdir, "a.bin")
	rown := filepath.Join(rdir, ".catsync-tmp-a.bin-0123456789abcdef01234567")
	if err := os.WriteFile(rfinal, []byte("final"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(rown, []byte("temp"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := helperConfig(t, t.TempDir(), envRealServer+"=1")
	err := cfg.WithClient(context.Background(), func(c *sftp.Client) error {
		if err := RemoveOwnRemoteTemp(c, rfinal, rfinal); !errors.Is(err, ErrNotOwnTemp) {
			t.Errorf("RemoveOwnRemoteTemp(final, final) = %v, want ErrNotOwnTemp", err)
		}
		if err := RemoveOwnRemoteTemp(c, rfinal, rown); err != nil {
			return err
		}
		return RemoveOwnRemoteTemp(c, rfinal, rown) // now missing: success
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(rown); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("own remote temp still there: %v", err)
	}
	if _, err := os.Stat(rfinal); err != nil {
		t.Errorf("remote final touched: %v", err)
	}
}
