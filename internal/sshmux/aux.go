package sshmux

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync"

	"github.com/dotfrankruan/CatSync/internal/process"
)

// How auxiliary commands behave when the master cannot serve them.
//
// OpenSSH's mux client (mux.c) already falls back to a direct connection in
// most failure cases: muxclient() returns -1 and ssh.c connects normally
// when the control socket is missing or refuses connections, when the hello
// exchange or alive check fails, and when the session request is answered
// with MUX_S_FAILURE or MUX_S_PERMISSION_DENIED. The last case is what
// sshd's MaxSessions produces: sshd refuses the extra session channel
// ("no more sessions" in its log; SSH2_OPEN_ADMINISTRATIVELY_PROHIBITED
// with the message "open failed" on the wire, which the master's own
// channels.c logs as "channel N: open failed: administratively prohibited:
// open failed" to its detached, discarded stderr), mux_session_confirm
// answers the client with MUX_S_FAILURE "Session open refused by peer", and
// the client prints
//
//	mux_client_request_session: session request failed: Session open refused by peer
//
// before connecting directly. That direct connection is a fresh
// authentication, which may prompt during progress. Other paths in
// mux_client_request_session are fatal and exit 255 without trying a
// direct connection ("write packet: ...", "send fds failed", "master
// returned error: ..."), and a master that dies after opening the session
// makes the client exit 255 with nothing on stderr at the default log
// level ("Control master terminated unexpectedly" is debug2).
//
// Master.Run therefore:
//   - caps concurrent mux clients (DefaultMaxClients) and lowers the cap by
//     one after each refusal, so a server with MaxSessions 1 keeps working
//     through the master;
//   - stops routing through the master (ControlPath=none) once it is gone
//     or refuses even a single session, so later commands neither print
//     "Control socket connect(...)" noise nor fail first;
//   - retries a command once over a direct connection when the mux attempt
//     failed with exit 255, wrote nothing to stdout, and printed nothing but
//     mux-client lines (or nothing at all while the master is no longer
//     answering). Only idempotent commands are routed through Run.
//   - strips mux-client lines from the stderr the caller sees, so error
//     messages and authentication classification read the real error.

// muxLineKind classifies one stderr line of an auxiliary ssh command.
type muxLineKind int

const (
	lineOther muxLineKind = iota
	// lineRefused: the master is up but the server refused the session.
	lineRefused
	// lineBroken: the master is gone or the mux exchange failed.
	lineBroken
)

// classifyLine recognises the mux client's own diagnostics. error_f and
// fatal_f prefix the function name ("mux_client_request_session: ...",
// "muxclient: ..."); releases before 8.5 print the same prefix through
// "%s: " __func__. A client with ControlMaster=no reports a dead master's
// socket as "Control socket connect(PATH): Connection refused"; the only
// ControlPath on an auxiliary argv is CatSync's own.
func classifyLine(line string) muxLineKind {
	line = strings.TrimSpace(line)
	switch {
	case strings.Contains(line, "Session open refused by peer"),
		strings.HasPrefix(line, "Master refused session request"):
		return lineRefused
	case strings.HasPrefix(line, "mux_client_"),
		strings.HasPrefix(line, "muxclient: "),
		strings.HasPrefix(line, "Control socket connect("):
		return lineBroken
	}
	return lineOther
}

// maxFilterLine bounds the partial line muxFilter holds; mux diagnostics
// are far shorter, so a longer line is passed through as ordinary output.
const maxFilterLine = 4 << 10

// muxFilter forwards an auxiliary command's stderr to dst without the mux
// client's diagnostics, and records which kinds it saw.
type muxFilter struct {
	mu      sync.Mutex
	dst     io.Writer
	partial []byte
	refused bool
	broken  bool
	first   string // first mux line, for warnings
	other   bool   // any other non-blank line was forwarded
}

func newMuxFilter(dst io.Writer) *muxFilter { return &muxFilter{dst: dst} }

func (f *muxFilter) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.partial = append(f.partial, p...)
	for {
		i := bytes.IndexByte(f.partial, '\n')
		if i < 0 {
			break
		}
		f.emit(f.partial[:i+1])
		f.partial = f.partial[i+1:]
	}
	if len(f.partial) > maxFilterLine {
		f.emit(f.partial)
		f.partial = nil
	}
	return len(p), nil
}

// flush emits a trailing line without a newline.
func (f *muxFilter) flush() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.partial) > 0 {
		f.emit(f.partial)
		f.partial = nil
	}
}

func (f *muxFilter) emit(line []byte) {
	text := strings.TrimRight(string(line), "\r\n")
	switch classifyLine(text) {
	case lineRefused:
		f.refused = true
		f.noteFirst(text)
		return
	case lineBroken:
		f.broken = true
		f.noteFirst(text)
		return
	}
	if strings.TrimSpace(text) != "" {
		f.other = true
	}
	if f.dst != nil {
		// A failing destination must not abort the command; the caller's
		// writer is an in-memory buffer or the terminal.
		_, _ = f.dst.Write(line)
	}
}

func (f *muxFilter) noteFirst(text string) {
	if f.first == "" {
		f.first = strings.TrimSpace(text)
	}
}

// countingWriter counts the bytes written through it.
type countingWriter struct {
	mu  sync.Mutex
	dst io.Writer
	n   int64
}

func (w *countingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	w.n += int64(len(p))
	w.mu.Unlock()
	if w.dst == nil {
		return len(p), nil
	}
	return w.dst.Write(p)
}

func (w *countingWriter) count() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.n
}

// usesSocket reports whether args route through the control socket sock.
func usesSocket(args []string, sock string) bool {
	want := "ControlPath=" + sock
	for _, a := range args {
		if a == want {
			return true
		}
	}
	return false
}

// directArgs returns a copy of args that connects directly: the
// ControlPath=sock option becomes ControlPath=none. ControlMaster=no stays,
// so the result is exactly the data-stream opt-out.
func directArgs(args []string, sock string) []string {
	want := "ControlPath=" + sock
	out := make([]string, len(args))
	for i, a := range args {
		if a == want {
			a = "ControlPath=none"
		}
		out[i] = a
	}
	return out
}

// gate is a counting semaphore whose limit can shrink while in use.
type gate struct {
	mu    sync.Mutex
	limit int
	inUse int
	wake  chan struct{}
}

func newGate(limit int) *gate {
	if limit < 1 {
		limit = 1
	}
	return &gate{limit: limit, wake: make(chan struct{})}
}

func (g *gate) acquire(ctx context.Context) error {
	for {
		g.mu.Lock()
		if g.inUse < g.limit {
			g.inUse++
			g.mu.Unlock()
			return nil
		}
		w := g.wake
		g.mu.Unlock()
		select {
		case <-w:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (g *gate) release() {
	g.mu.Lock()
	g.inUse--
	close(g.wake)
	g.wake = make(chan struct{})
	g.mu.Unlock()
}

// shrink lowers the limit by one and reports whether it was already 1
// (the server refused a session with no other mux client in flight that
// CatSync counted).
func (g *gate) shrink() (atFloor bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.limit <= 1 {
		return true
	}
	g.limit--
	return false
}

func (g *gate) currentLimit() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.limit
}

// retryable reports a mux attempt that failed before the remote command
// produced anything: ssh's own exit status 255, no stdout, and no stderr
// besides mux-client lines.
func retryable(err error, stdoutBytes int64, f *muxFilter) bool {
	var exitErr *process.ExitError
	if !errors.As(err, &exitErr) || exitErr.Code != 255 {
		return false
	}
	return stdoutBytes == 0 && !f.other
}
