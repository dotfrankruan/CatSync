//go:build unix

package cli

import (
	"context"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/dotfrankruan/CatSync/internal/process"
	"github.com/dotfrankruan/CatSync/internal/sshmux"
)

// signalContext returns a context cancelled on SIGINT, SIGTERM, or SIGHUP,
// so an interrupted transfer terminates and reaps its subprocesses and
// leaves a resumable run behind. The received signal is recorded in a
// process.CancelSignal so subprocesses get the same signal forwarded to
// their process group rather than a generic termination.
//
// SIGHUP (the terminal or the SSH session running catsync closed) is
// handled only when it is not ignored, so "nohup catsync ..." keeps
// running after a hangup as before.
//
// The handler stays installed until stop is called, so a second signal
// during the cleanup the first one started is not the default action
// straight away: it first stops any ssh multiplexing master with a short
// bounded "ssh -O exit" and removes its control directory
// (sshmux.CloseAllNow), then re-raises the signal with its default action,
// so the process still dies by that signal at once.
func signalContext() (context.Context, context.CancelFunc) {
	return signalContextWith(func(sig os.Signal) {
		sshmux.CloseAllNow(sshmux.EmergencyTimeout)
		signal.Reset(sig)
		if s, ok := sig.(syscall.Signal); ok {
			_ = syscall.Kill(os.Getpid(), s)
		}
		// The default action of every handled signal terminates; this is
		// only reached if the re-raise was not delivered.
		code := 1
		if s, ok := sig.(syscall.Signal); ok {
			code = 128 + int(s)
		}
		os.Exit(code)
	})
}

// handledSignals lists the signals signalContext handles.
func handledSignals() []os.Signal {
	sigs := []os.Signal{os.Interrupt, syscall.SIGTERM}
	if !signal.Ignored(syscall.SIGHUP) {
		sigs = append(sigs, syscall.SIGHUP)
	}
	return sigs
}

// signalContextWith is signalContext with the second-signal action
// injectable for tests.
func signalContextWith(second func(os.Signal)) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	slot := process.NewCancelSignal()
	ctx = process.WithCancelSignal(ctx, slot)
	ch := make(chan os.Signal, 2)
	signal.Notify(ch, handledSignals()...)
	done := make(chan struct{})
	go func() {
		defer signal.Stop(ch)
		select {
		case sig := <-ch:
			slot.Set(sig)
			cancel()
		case <-done:
			return
		}
		select {
		case sig := <-ch:
			signal.Stop(ch)
			second(sig)
		case <-done:
		}
	}()
	var once sync.Once
	return ctx, func() {
		once.Do(func() { close(done) })
		cancel()
	}
}
