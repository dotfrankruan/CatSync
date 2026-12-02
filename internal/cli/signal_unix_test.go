//go:build unix

package cli

import (
	"os"
	"os/signal"
	"syscall"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/process"
)

func waitDone(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not happen", what)
	}
}

// TestSignalContextSecondSignal: the first signal cancels the context and
// is recorded for subprocesses; a second one during cleanup reaches the
// emergency action instead of killing the process outright.
func TestSignalContextSecondSignal(t *testing.T) {
	second := make(chan os.Signal, 1)
	ctx, stop := signalContextWith(func(sig os.Signal) { second <- sig })
	defer stop()
	if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
		t.Fatal(err)
	}
	waitDone(t, ctx.Done(), "cancellation on SIGINT")
	slot, ok := process.CancelSignalFromContext(ctx)
	if !ok {
		t.Fatal("no cancel signal slot")
	}
	if sig, ok := slot.Get(); !ok || sig != os.Interrupt {
		t.Errorf("recorded signal = %v, %v; want SIGINT", sig, ok)
	}
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case sig := <-second:
		if sig != syscall.SIGTERM {
			t.Errorf("second signal = %v, want SIGTERM", sig)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the second signal did not reach the emergency action")
	}
}

// TestSignalContextHandlesSIGHUP: a closed terminal or SSH session cancels
// the run like Ctrl-C, so cleanup (including ssh -O exit) runs.
func TestSignalContextHandlesSIGHUP(t *testing.T) {
	if signal.Ignored(syscall.SIGHUP) {
		t.Skip("SIGHUP is ignored in this environment (nohup)")
	}
	ctx, stop := signalContextWith(func(os.Signal) {})
	defer stop()
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	waitDone(t, ctx.Done(), "cancellation on SIGHUP")
	slot, _ := process.CancelSignalFromContext(ctx)
	if sig, ok := slot.Get(); !ok || sig != syscall.SIGHUP {
		t.Errorf("recorded signal = %v, %v; want SIGHUP", sig, ok)
	}
}

// TestSignalContextStopWithoutSignal: stop cancels the context and ends
// the handler without any signal.
func TestSignalContextStopWithoutSignal(t *testing.T) {
	called := make(chan struct{}, 1)
	ctx, stop := signalContextWith(func(os.Signal) { called <- struct{}{} })
	stop()
	stop()
	waitDone(t, ctx.Done(), "cancellation by stop")
	select {
	case <-called:
		t.Error("emergency action ran without a signal")
	default:
	}
}

// TestHandledSignalsRespectNohup: SIGHUP is only handled when it is not
// ignored, so nohup keeps working.
func TestHandledSignalsRespectNohup(t *testing.T) {
	has := func() bool {
		for _, s := range handledSignals() {
			if s == syscall.SIGHUP {
				return true
			}
		}
		return false
	}
	if got := has(); got == signal.Ignored(syscall.SIGHUP) {
		t.Errorf("SIGHUP handled = %v while ignored = %v", got, signal.Ignored(syscall.SIGHUP))
	}
}
