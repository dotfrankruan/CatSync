//go:build unix

package executor

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/backend/multistream"
	"github.com/dotfrankruan/CatSync/internal/state"
	"github.com/dotfrankruan/CatSync/internal/testutil/mockexec"
)

// poolEventLog records the SFTP pool events of the native stages with the
// time they arrived.
type poolEventLog struct {
	mu  sync.Mutex
	evs []stagePoolEvent
}

type stagePoolEvent struct {
	stage string
	ev    multistream.SessionEvent
	at    time.Time
}

func (l *poolEventLog) hook(stage string, ev multistream.SessionEvent) {
	l.mu.Lock()
	l.evs = append(l.evs, stagePoolEvent{stage, ev, time.Now()})
	l.mu.Unlock()
}

func (l *poolEventLog) all() []stagePoolEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]stagePoolEvent(nil), l.evs...)
}

// maxConcurrentDials is the largest number of one stage's ramp dials in
// progress (between EventDialStart and its ready or failed event) at once.
func (l *poolEventLog) maxConcurrentDials(stage string) int {
	type edge struct {
		at    time.Time
		delta int
	}
	var edges []edge
	for _, e := range l.all() {
		if e.stage != stage || !e.ev.Ramp {
			continue
		}
		switch e.ev.Kind {
		case multistream.EventDialStart:
			edges = append(edges, edge{e.at, 1})
		case multistream.EventSessionReady, multistream.EventDialFailed:
			edges = append(edges, edge{e.at, -1})
		}
	}
	sort.SliceStable(edges, func(i, j int) bool {
		if !edges[i].at.Equal(edges[j].at) {
			return edges[i].at.Before(edges[j].at)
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

// setRsyncLoginHold sets rsyncLoginHold for one test.
func setRsyncLoginHold(t *testing.T, d time.Duration) {
	t.Helper()
	old := rsyncLoginHold
	rsyncLoginHold = d
	t.Cleanup(func() { rsyncLoginHold = old })
}

// budgetResult captures the overlap budget when the stages returned.
type budgetResult struct {
	mu         sync.Mutex
	called     bool
	used, peak int
}

func (b *budgetResult) hook(used, peak int) {
	b.mu.Lock()
	b.called, b.used, b.peak = true, used, peak
	b.mu.Unlock()
}

func (b *budgetResult) get() (called bool, used, peak int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.called, b.used, b.peak
}

// remoteCommandInvocations returns the ssh invocations whose remote command
// starts with word (the per-file touch and test -ef commands).
func remoteCommandInvocations(invs []mockexec.Invocation, word string) []mockexec.Invocation {
	var out []mockexec.Invocation
	for _, inv := range toolInvocations(invs, "ssh") {
		for _, a := range inv.Args {
			if a == word {
				out = append(out, inv)
				break
			}
		}
	}
	return out
}

// TestOverlapBudgetHoldsUnderConcurrentDials: --jobs 3 --streams 4 gives a
// budget of 12. Three rsync batches hold 3 slots until native-large ends,
// so the large-file pool, which could hold 12 sessions, gets at most 9. Its
// background dials run up to 4 at once (each login takes 50 ms), and the
// SFTP data is held until 9 handles exist, so the pool must ramp right up
// to the budget while the batches run. The peak of live rsync plus SFTP
// processes, measured on the processes, is exactly the budget; every slot
// is back when the stages return; and every SFTP dial and per-file ssh
// command carries BatchMode.
func TestOverlapBudgetHoldsUnderConcurrentDials(t *testing.T) {
	requireSFTPServer(t)
	h := newHarness(t)
	for i := 0; i < 6; i++ {
		h.writeSrc(fmt.Sprintf("small-%d.txt", i), 400) // two per batch: 3 batches
	}
	for i := 0; i < 3; i++ {
		h.writeRandomSrc(fmt.Sprintf("big-%d.bin", i), 1<<20)
	}
	track := filepath.Join(t.TempDir(), "track.log")
	release := filepath.Join(t.TempDir(), "native-large-done")
	h.scriptSSHFreshDest(h.writeManifest("post", manifestContent()))
	h.writeScript("rsync", "track_log="+track+"\nwait_for="+release+"\nexit=0\n")

	// The mock rsync prints nothing until native-large has finished, so
	// each batch would count as logging in for the whole rsyncLoginHold:
	// model a quick login instead, so the pools' concurrent dials are what
	// this test measures.
	setRsyncLoginHold(t, 50*time.Millisecond)

	cfg := h.configNative()
	cfg.Jobs, cfg.Streams = 3, 4
	cfg.Verify = state.VerifyNone
	budget := overlapBudget(cfg.Jobs, cfg.Streams)
	poolMax := budget - 3
	cfg.Env = h.nativeEnv(
		mockexec.EnvSFTPTrackLog+"="+track,
		mockexec.EnvSFTPDialDelayMS+"=50",
		fmt.Sprintf("%s=%d", mockexec.EnvSFTPHoldData, poolMax),
	)
	stages := &stageLog{on: func(stage, event string) {
		if stage == "native-large" && event == "end" {
			if err := os.WriteFile(release, nil, 0o600); err != nil {
				t.Error(err)
			}
		}
	}}
	pools := &poolEventLog{}
	res := &budgetResult{}
	run, err := syncWith(context.Background(), cfg, func(e *Executor) {
		withStageLog(stages, false)(e)
		e.sessionEventHook = pools.hook
		e.overlapDoneHook = res.hook
	})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if run.Status != state.StatusCompleted {
		t.Fatalf("run = %s (%q), want completed", run.Status, run.Error)
	}
	if !stages.at(t, "native-large", "end").Before(stages.at(t, "parallel-rsync", "end")) {
		t.Fatal("native-large did not finish while the rsync batches were running")
	}
	if peak := maxObservedConcurrency(t, track); peak != budget {
		t.Errorf("peak live rsync + sftp processes = %d, want exactly the budget %d", peak, budget)
	}
	called, used, peak := res.get()
	if !called {
		t.Fatal("the stages did not overlap")
	}
	if used != 0 {
		t.Errorf("budget slots still held after the stages returned = %d, want 0", used)
	}
	if peak != budget {
		t.Errorf("budget peak = %d, want %d", peak, budget)
	}
	if got := pools.maxConcurrentDials("native-large"); got < 2 || got > multistream.DefaultDialConcurrency {
		t.Errorf("concurrent native-large ramp dials = %d, want 2..%d", got, multistream.DefaultDialConcurrency)
	}
	ready := 0
	for _, e := range pools.all() {
		if e.ev.Kind == multistream.EventDialStart && (!e.ev.BatchMode || e.ev.Probe) {
			t.Errorf("%s session %d dial %+v: want BatchMode and no probe while stages overlap", e.stage, e.ev.Session, e.ev)
		}
		if e.stage == "native-large" && e.ev.Kind == multistream.EventSessionReady {
			ready++
		}
	}
	if ready != poolMax {
		t.Errorf("native-large sessions established = %d, want %d (the budget left by the batches)", ready, poolMax)
	}
	for i := 0; i < 3; i++ {
		h.requireSameFile(fmt.Sprintf("big-%d.bin", i))
	}
	invs := h.invocations()
	for _, inv := range sftpSessionInvocations(invs) {
		if !hasBatchMode(inv.Args) {
			t.Errorf("sftp session %q lacks BatchMode while stages overlap", inv.Args)
		}
	}
	touches := remoteCommandInvocations(invs, "touch")
	if len(touches) == 0 {
		t.Fatal("no per-file touch command ran")
	}
	for _, inv := range append(touches, remoteCommandInvocations(invs, "test")...) {
		if !hasBatchMode(inv.Args) {
			t.Errorf("per-file ssh command %q lacks BatchMode while stages overlap", inv.Args)
		}
	}
}

// TestOverlapNoPromptPoolsNeverGoEager pins the prompt-safety rule for the
// SFTP pools: the run-wide BatchMode probe passes, but the server rejects
// every BatchMode SFTP login (as for a password-only account). A pool of an
// overlapping stage must not fall back to its eager, prompting ramp: no
// SFTP login without BatchMode and no per-pool probe happen while another
// stage runs. With --on-auth-failure retry, the failed stage is retried
// only after every overlapping stage returned, and only then may a login
// without BatchMode (which could prompt) run.
func TestOverlapNoPromptPoolsNeverGoEager(t *testing.T) {
	requireSFTPServer(t)
	for _, retry := range []bool{false, true} {
		t.Run(fmt.Sprintf("retry=%v", retry), func(t *testing.T) {
			h := newHarness(t)
			for i := 0; i < 2; i++ {
				h.writeSrc(fmt.Sprintf("small-%d.txt", i), 10)
			}
			h.writeRandomSrc("big.bin", 4096)
			h.scriptSSHFreshDest(h.writeManifest("post", manifestContent()))
			h.writeScript("rsync", "sleep_ms=300\nexit=0\n")

			var out synchronizedBuffer
			cfg := h.configNative()
			cfg.Verify = state.VerifyNone
			cfg.Streams = 4
			cfg.Stdout, cfg.Stderr = &out, &out
			cfg.Env = h.nativeEnv(mockexec.EnvSFTPRejectBatch + "=1")
			var prompts []time.Time
			var promptsMu sync.Mutex
			if retry {
				cfg.AuthRetry = 1
				cfg.Prompt = func(string) (bool, error) {
					promptsMu.Lock()
					prompts = append(prompts, time.Now())
					promptsMu.Unlock()
					return true, nil
				}
			}
			stages := &stageLog{}
			pools := &poolEventLog{}
			run, _ := syncWith(context.Background(), cfg, func(e *Executor) {
				withStageLog(stages, false)(e)
				e.sessionEventHook = pools.hook
			})
			if run == nil {
				t.Fatal("no run")
			}
			if !stages.at(t, "native-large", "start").Before(stages.at(t, "parallel-rsync", "end")) {
				t.Fatal("the new-file stages did not overlap")
			}
			overlapEnd := stages.at(t, "parallel-rsync", "end")
			if end := stages.at(t, "native-large", "end"); end.After(overlapEnd) {
				overlapEnd = end
			}
			interactive, probes := 0, 0
			for _, e := range pools.all() {
				if e.ev.Kind != multistream.EventDialStart {
					continue
				}
				if e.ev.Probe {
					probes++
					if !e.at.After(overlapEnd) {
						t.Errorf("%s ran a per-pool BatchMode probe (session %d) while stages overlapped", e.stage, e.ev.Session)
					}
				}
				if !e.ev.BatchMode {
					interactive++
					if !e.at.After(overlapEnd) {
						t.Errorf("%s session %d dialed without BatchMode at %v, while stages overlapped (until %v)", e.stage, e.ev.Session, e.at, overlapEnd)
					}
				}
			}
			eagerNote := strings.Contains(out.String(), "ssh could not log in without input")
			byPath := map[string]state.Task{}
			for _, task := range run.Tasks {
				byPath[task.Path] = task
			}
			for i := 0; i < 2; i++ {
				if got := byPath[fmt.Sprintf("small-%d.txt", i)].Status; got != state.StatusCompleted {
					t.Errorf("small-%d.txt = %s, want completed", i, got)
				}
			}
			if !retry {
				if eagerNote || probes != 0 {
					t.Errorf("a pool selected its eager (prompting) ramp (%d probes):\n%s", probes, out.String())
				}
				if interactive != 0 {
					t.Errorf("logins without BatchMode = %d, want 0", interactive)
				}
				if got := byPath["big.bin"].Status; got != state.StatusFailed {
					t.Errorf("big.bin = %s, want failed (BatchMode rejected, no eager fallback)", got)
				}
				return
			}
			if len(prompts) != 1 || !prompts[0].After(overlapEnd) {
				t.Errorf("prompts at %v, want exactly one after the overlap ended at %v", prompts, overlapEnd)
			}
			if !stages.has("native-large", "retry") {
				t.Fatal("native-large was not retried after re-authentication")
			}
			// The retry runs alone, with the historical behavior: an
			// interactive session 0, the per-pool probe (rejected), and the
			// eager ramp, all after the overlap.
			if interactive == 0 || probes != 1 || !eagerNote {
				t.Errorf("sequential retry: %d interactive logins, %d probes, eager note %v; want >0, 1, true", interactive, probes, eagerNote)
			}
			if got := byPath["big.bin"].Status; got != state.StatusCompleted {
				t.Errorf("big.bin = %s (%q), want completed by the sequential retry", got, byPath["big.bin"].Error)
			}
		})
	}
}

// TestOverlapFirstSessionReservations: each native stage's first SFTP
// session has a reserved slot, so the other pool's concurrent background
// dials cannot take it; an unused reservation goes back to the budget when
// the stage returns; and every slot is returned exactly once.
func TestOverlapFirstSessionReservations(t *testing.T) {
	ov := &overlapRun{budget: newConnBudget(4), firstReserved: map[string]bool{}}
	ov.smallReserved = ov.budget.tryAcquire(1) // parallel-rsync
	for _, st := range []string{"native-small", "native-large"} {
		if ov.budget.tryAcquire(1) == 1 {
			ov.firstReserved[st] = true
		}
	}
	large, small := ov.admitFor("native-large"), ov.admitFor("native-small")

	// native-large ramps: its first session and one more fit; the third
	// waits, although the budget still holds native-small's reservation.
	var releases []func()
	for i := 0; i < 2; i++ {
		rel, err := large(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		releases = append(releases, rel)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := large(ctx); err == nil {
		t.Fatal("a third native-large session was admitted into native-small's reserved slot")
	}
	// native-small's first session needs no free slot.
	rel, err := small(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	releases = append(releases, rel)
	if used, _ := ov.budget.stats(); used != 4 {
		t.Errorf("budget used = %d, want 4", used)
	}
	ov.releaseFirstReservation("native-small") // already used: no-op
	ov.releaseFirstReservation("native-large")
	for _, rel := range releases {
		rel()
		rel() // idempotent
	}
	ov.budget.release(ov.takeSmallReservation())
	if used, peak := ov.budget.stats(); used != 0 || peak != 4 {
		t.Errorf("budget used %d peak %d, want 0 and 4", used, peak)
	}

	// A stage that never dials returns its reservation.
	ov2 := &overlapRun{budget: newConnBudget(2), firstReserved: map[string]bool{"native-large": true}}
	ov2.budget.tryAcquire(1)
	ov2.releaseFirstReservation("native-large")
	ov2.releaseFirstReservation("native-large")
	if used, _ := ov2.budget.stats(); used != 0 {
		t.Errorf("unused reservation not returned: used %d", used)
	}
}
