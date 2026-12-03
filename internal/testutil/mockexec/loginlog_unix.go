//go:build unix

package mockexec

import (
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// loginSpan brackets one emulated login in EnvSSHLoginLog with a "start"
// and exactly one "end" line, also when the login is aborted by SIGTERM or
// SIGINT (the signals process.Run sends a cancelled command).
//
// The signals are caught before "start" is written and released only after
// "end" is written. Otherwise a signal that lands between the two writes and
// the handler's lifetime (Go's default action for SIGTERM ends the process
// at once) leaves a "start" without an "end", and tests that count logins in
// progress would count that dead process as logging in for the rest of the
// run. A signal that arrives before beginLogin installs the handler ends the
// process before it logged anything, which only undercounts.
type loginSpan struct {
	path string
	sigs chan os.Signal

	mu    sync.Mutex
	ended bool
}

// beginLogin starts a login span; path may be empty (nothing is logged, but
// the signals are still delivered on sigs).
func beginLogin(path string) *loginSpan {
	l := &loginSpan{path: path, sigs: make(chan os.Signal, 1)}
	signal.Notify(l.sigs, syscall.SIGTERM, syscall.SIGINT)
	if path != "" {
		appendLine(path, "start")
	}
	return l
}

// end writes the span's "end" line once and stops catching the signals.
func (l *loginSpan) end() {
	l.mu.Lock()
	if !l.ended {
		l.ended = true
		if l.path != "" {
			appendLine(l.path, "end")
		}
	}
	l.mu.Unlock()
	signal.Stop(l.sigs)
}

// pending reports whether a caught signal is waiting on sigs, for a caller
// that stops watching sigs (after end) and must not lose the signal.
func (l *loginSpan) pending() bool {
	select {
	case <-l.sigs:
		return true
	default:
		return false
	}
}

// dieOnSignal makes a caught signal end the span and then the process with
// that signal's default action, as if no handler had been installed. For a
// span whose caller does not wait on sigs itself.
func (l *loginSpan) dieOnSignal() {
	go func() {
		sig := <-l.sigs
		l.end()
		signal.Reset(sig)
		s, _ := sig.(syscall.Signal)
		_ = syscall.Kill(os.Getpid(), s)
		// The re-raised signal is delivered asynchronously; the exit is
		// only a backstop.
		time.Sleep(time.Second)
		os.Exit(128 + int(s))
	}()
}

// holdThisSFTPSession reports whether this SFTP invocation is the
// EnvSFTPHoldFrom-th or later in EnvRecordDir. The count is kept under an
// exclusive flock, so concurrent dials each get a distinct number.
func holdThisSFTPSession() bool {
	from := envPositive(EnvSFTPHoldFrom)
	dir := os.Getenv(EnvRecordDir)
	if from <= 0 || dir == "" {
		return false
	}
	f, err := os.OpenFile(filepath.Join(dir, "sftp-hold-count"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return false
	}
	defer f.Close()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return false
	}
	defer func() { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN) }()
	var count int
	if data, err := io.ReadAll(f); err == nil {
		count, _ = strconv.Atoi(strings.TrimSpace(string(data)))
	}
	count++
	if _, err := f.WriteAt([]byte(strconv.Itoa(count)+"\n"), 0); err != nil {
		return false
	}
	return count >= from
}
