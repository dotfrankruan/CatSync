//go:build unix

package multistream

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// testBudget is a counting semaphore standing in for the executor's
// run-wide connection budget.
type testBudget struct {
	mu         sync.Mutex
	cap        int
	used, peak int
	waiting    int
	changed    chan struct{}
}

func newTestBudget(n int) *testBudget {
	return &testBudget{cap: n, changed: make(chan struct{})}
}

func (b *testBudget) admit(ctx context.Context) (func(), error) {
	b.mu.Lock()
	for b.used >= b.cap {
		ch := b.changed
		b.waiting++
		b.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			b.mu.Lock()
			b.waiting--
			b.mu.Unlock()
			return nil, ctx.Err()
		}
		b.mu.Lock()
		b.waiting--
	}
	b.used++
	if b.used > b.peak {
		b.peak = b.used
	}
	b.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			b.used--
			close(b.changed)
			b.changed = make(chan struct{})
			b.mu.Unlock()
		})
	}, nil
}

func (b *testBudget) snapshot() (used, peak, waiting int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used, b.peak, b.waiting
}

// TestSessionPoolNoPromptDialsEverySessionWithBatchMode: a caller that has
// proven ssh needs no input gets no probe, BatchMode on every dial (the first
// included), and a lease as soon as one session is up.
func TestSessionPoolNoPromptDialsEverySessionWithBatchMode(t *testing.T) {
	dir := t.TempDir()
	gate := filepath.Join(t.TempDir(), "open")
	cfg := helperConfig(t, dir, envGateFrom+"=2", envGate+"="+gate)
	cfg.NoPrompt = true
	p := newTestPool(t, context.Background(), cfg, 3)
	l, err := p.Acquire(context.Background(), 3)
	if err != nil {
		t.Fatal(err)
	}
	if st := p.Stats(); st.Established != 1 {
		t.Errorf("established at lease time = %d, want 1 (no probe, the ramp is gated)", st.Established)
	}
	if err := os.WriteFile(gate, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the background ramp", func() bool { return p.Stats().Established == 3 })
	l.Release()
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	argvs := sftpArgvs(t, dir)
	if len(argvs) != 3 {
		t.Fatalf("sftp dials = %d, want 3", len(argvs))
	}
	for i, a := range argvs {
		if !argvHasBatchMode(a) {
			t.Errorf("dial %d %q lacks -o BatchMode=yes under NoPrompt", i, a)
		}
	}
	assertAllDead(t, dir, 3)
}

// TestSessionPoolAdmitSharesBudget: two pools that could hold 3 sessions
// each share a budget of 3. Every dial waits for a slot, the total never
// exceeds the budget, the transfers on both pools still finish, and every
// slot comes back when the pools close.
func TestSessionPoolAdmitSharesBudget(t *testing.T) {
	env := newTransferEnv(t, 64<<10, 8<<10)
	budget := newTestBudget(3)
	var pools []*SessionPool
	var dirs []string
	for i := 0; i < 2; i++ {
		dir := t.TempDir()
		cfg := helperConfig(t, dir, envRealServer+"=1")
		cfg.NoPrompt = true
		cfg.Admit = budget.admit
		pools = append(pools, newTestPool(t, context.Background(), cfg, 3))
		dirs = append(dirs, dir)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			p := pools[i%2]
			opts := env.opts
			opts.SFTP, opts.Pool = p.cfg, p
			opts.Streams, opts.Workers = 3, 3
			opts.CheckpointPath = filepath.Join(t.TempDir(), "ckpt")
			final := path.Join(env.remoteDir, fmt.Sprintf("f%d.bin", i))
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
	for _, p := range pools {
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
	}
	used, peak, _ := budget.snapshot()
	if peak > 3 {
		t.Errorf("budget peak = %d, want at most 3", peak)
	}
	if used != 0 {
		t.Errorf("budget slots still held after Close = %d, want 0", used)
	}
	for _, dir := range dirs {
		assertAllDead(t, dir, 1)
	}
}

// TestSessionPoolCloseAbortsAdmitWait: ramp dials waiting for a budget slot
// (both remaining sessions, dialed concurrently) are not failures, are not
// counted as started, and do not keep Close waiting.
func TestSessionPoolCloseAbortsAdmitWait(t *testing.T) {
	dir := t.TempDir()
	budget := newTestBudget(1)
	cfg := helperConfig(t, dir)
	cfg.NoPrompt = true
	cfg.Admit = budget.admit
	events := &eventLog{}
	cfg.OnEvent = events.add
	p := newTestPool(t, context.Background(), cfg, 3)
	l, err := p.Acquire(context.Background(), 3)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "both ramp dials to wait for a slot", func() bool {
		_, _, waiting := budget.snapshot()
		return waiting == 2
	})
	l.Release()
	done := make(chan error, 1)
	go func() { done <- p.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not abort the dial waiting for a budget slot")
	}
	if used, _, waiting := budget.snapshot(); used != 0 || waiting != 0 {
		t.Errorf("budget after Close: used %d waiting %d, want 0 and 0", used, waiting)
	}
	if failed := events.find(EventDialFailed); len(failed) != 0 {
		t.Errorf("dial failures = %+v, want none (an aborted wait is not a failure)", failed)
	}
	if st := p.Stats(); st.Started != 1 {
		t.Errorf("dials started = %d, want 1", st.Started)
	}
	assertAllDead(t, dir, 1)
}
