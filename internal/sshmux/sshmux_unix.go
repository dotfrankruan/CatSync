//go:build unix

package sshmux

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/dotfrankruan/CatSync/internal/process"
)

// Supported reports whether this platform's OpenSSH implements connection
// multiplexing.
func Supported() bool { return true }

// startGrace bounds how long a cancelled master start may take to honour
// SIGTERM before it is killed.
const startGrace = 5 * time.Second

// exitTimeout bounds "ssh -O exit" during cleanup.
const exitTimeout = 10 * time.Second

// stderrLimit bounds the master diagnostics forwarded after start.
const stderrLimit = 8 << 10

// Master is one running private multiplexing master. Close stops it and
// removes its control directory; it is safe to call more than once.
type Master struct {
	cfg  Config
	dir  string
	sock string

	gate *gate
	// dead is set once the master is gone or refuses sessions; Run then
	// connects every command directly (ControlPath=none).
	dead     atomic.Bool
	warnOnce sync.Once

	stopKeepalive chan struct{}
	keepaliveDone chan struct{}

	once     sync.Once
	closeErr error
}

// Start creates the private control directory, starts the master in the
// foreground, and returns once it has authenticated and created its control
// socket. Any password, passphrase, PIN, or host-key prompt therefore
// happens here, before CatSync starts progress output.
//
// The master is not started through process.Run: "ssh -f" detaches into a
// new session after authentication, and process.Run's process-group
// cleanup would race that detach (and SIGKILL any ProxyCommand/ProxyJump
// helper the master keeps in the original group). The process stays in
// CatSync's process group while it authenticates, so a terminal prompt
// reaches it. Cancelling ctx sends SIGTERM, then SIGKILL after a grace
// period.
//
// Its stderr goes to a file in the control directory rather than a pipe:
// older OpenSSH releases keep stderr open in the backgrounded master, and a
// pipe would block Wait until the master exits.
//
// Before creating its own directory, Start removes control directories a
// killed CatSync left behind (see sweepStale).
func Start(ctx context.Context, cfg Config) (*Master, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	base := cfg.BaseDir
	if base == "" {
		base = defaultBaseDir()
	}
	sweepStale(base)
	dir, err := makeControlDir(base)
	if err != nil {
		return nil, err
	}
	m := &Master{cfg: cfg, dir: dir, sock: filepath.Join(dir, "m"), gate: newGate(cfg.maxClients())}
	if err := validControlPath(m.sock); err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	logPath := filepath.Join(dir, "master.log")
	logf, err := os.OpenFile(logPath, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, fmt.Errorf("sshmux: create master log: %w", err)
	}
	// Registered before the master can exist, so a second signal during
	// authentication still finds the directory to clean up.
	register(m)
	cmd := exec.CommandContext(ctx, cfg.program(), cfg.masterArgs(m.sock)...)
	if cfg.Env != nil {
		cmd.Env = append(os.Environ(), cfg.Env...)
	}
	cmd.Stdout = nil
	cmd.Stderr = logf
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = startGrace
	runErr := cmd.Run()
	diag := readBounded(logf)
	_ = logf.Close()
	if diag != "" && cfg.Stderr != nil {
		_, _ = io.WriteString(cfg.Stderr, diag)
		if !strings.HasSuffix(diag, "\n") {
			_, _ = io.WriteString(cfg.Stderr, "\n")
		}
	}
	if runErr != nil {
		// A master that forked before failing is not ours to wait for; ask
		// it to exit in case it did, then drop the directory.
		m.stop()
		if ctx.Err() != nil {
			return nil, fmt.Errorf("sshmux: start master: %w", ctx.Err())
		}
		return nil, fmt.Errorf("sshmux: start master: %w%s", runErr, firstLineSuffix(diag))
	}
	if !isSocket(m.sock) {
		m.stop()
		return nil, errors.New("sshmux: ssh exited without creating a control socket (the ssh program does not appear to support OpenSSH ControlMaster)")
	}
	m.stopKeepalive = make(chan struct{})
	m.keepaliveDone = make(chan struct{})
	go m.keepalive()
	return m, nil
}

// Dir returns the private control directory.
func (m *Master) Dir() string { return m.dir }

// SocketPath returns the control socket path.
func (m *Master) SocketPath() string { return m.sock }

// ClientOptions returns the ssh options of one auxiliary command routed
// through this master.
func (m *Master) ClientOptions() []string { return clientOptions(m.sock) }

// Serves reports whether the master was started for user@host. A control
// socket is bound to one connection, so a command for any other endpoint
// must never use it.
func (m *Master) Serves(user, host string) bool {
	return m != nil && m.cfg.User == user && m.cfg.Host == host
}

// Usable reports whether Run still routes commands through the master.
func (m *Master) Usable() bool { return m != nil && !m.dead.Load() }

// Run executes one auxiliary command whose argv carries ClientOptions. It
// must only be used for commands that are safe to run twice (idempotent or
// read-only), because a mux failure that OpenSSH does not recover from
// itself is retried once over a direct connection. See aux.go for the
// failure model. A spec that does not use this master's socket runs
// unchanged; a nil Master runs every spec unchanged.
func (m *Master) Run(ctx context.Context, spec process.Spec) error {
	return m.RunGated(ctx, spec, nil)
}

// RunGated is Run with a login gate: every attempt that connects directly
// (a nil Master, a spec without this master's socket, a master already
// given up, and the direct retry after a mux failure) runs inside
// direct(ctx, run), while the attempt through a live master runs without
// it, because a session on the master's connection is no new login. A nil
// direct runs every attempt as is.
//
// Two kinds of direct login happen inside a mux attempt, where direct
// cannot see them, because OpenSSH's own client falls back to a direct
// connection (see aux.go):
//   - the server refuses the mux session (MaxSessions). Each refusal
//     lowers the concurrency cap, and a refusal at a cap of one gives the
//     master up, so a run has at most MaxClients (DefaultMaxClients, 2)
//     of these;
//   - the master died and its stale socket refuses connections. The
//     attempts already in flight (at most the cap) and the ones that start
//     before the first of them reports it fall back; the first report gives
//     the master up, as does the keepalive probe.
//
// So at most a few logins per run escape direct, at most the cap at any
// moment. They carry the spec's own options (BatchMode included) like any
// direct attempt, so they cannot prompt when the caller asked for
// BatchMode.
func (m *Master) RunGated(ctx context.Context, spec process.Spec, direct func(ctx context.Context, run func() error) error) error {
	runDirect := func(spec process.Spec) error {
		if direct == nil {
			return process.Run(ctx, spec)
		}
		return direct(ctx, func() error { return process.Run(ctx, spec) })
	}
	if m == nil || !usesSocket(spec.Args, m.sock) {
		return runDirect(spec)
	}
	if m.dead.Load() {
		spec.Args = directArgs(spec.Args, m.sock)
		return runDirect(spec)
	}
	if err := m.gate.acquire(ctx); err != nil {
		return fmt.Errorf("process: %s: %w", spec.Name, err)
	}
	filter := newMuxFilter(spec.Stderr)
	stdout := &countingWriter{dst: spec.Stdout}
	attempt := spec
	attempt.Stderr = filter
	attempt.Stdout = stdout
	err := process.Run(ctx, attempt)
	m.gate.release()
	filter.flush()

	switch {
	case filter.refused:
		if m.gate.shrink() {
			m.markDead("the server refused a session even with one shared command in flight (" + filter.first + ")")
		}
	case filter.broken:
		m.markDead(filter.first)
	}
	if err == nil || ctx.Err() != nil || !retryable(err, stdout.count(), filter) {
		return err
	}
	if !filter.refused && !filter.broken {
		// Exit 255 with empty output is also how a remote failure
		// looks; it is a mux failure only if the master is gone now.
		if m.answers() {
			return err
		}
		m.markDead("the master exited while a command was using it")
	}
	retry := spec
	retry.Args = directArgs(spec.Args, m.sock)
	return runDirect(retry)
}

// markDead stops routing through the master and warns once.
func (m *Master) markDead(reason string) {
	if m.dead.Swap(true) {
		return
	}
	m.warnOnce.Do(func() {
		if m.cfg.Warn == nil {
			return
		}
		msg := "ssh connection sharing stopped"
		if reason != "" {
			msg += ": " + reason
		}
		m.cfg.Warn(msg + "; the remaining short ssh commands connect directly and may prompt for credentials")
	})
}

// keepalive probes the control socket every keepalive interval until
// Close. A probe keeps the ControlPersist idle timer from expiring during
// a long data stage; a socket that refuses connections means the master
// exited, so Run stops using it before any command fails on it.
func (m *Master) keepalive() {
	defer close(m.keepaliveDone)
	t := time.NewTicker(m.cfg.keepalive())
	defer t.Stop()
	for {
		select {
		case <-m.stopKeepalive:
			return
		case <-t.C:
			if m.dead.Load() {
				continue
			}
			if probeSocket(m.sock) == probeGone {
				m.markDead("the master exited")
			}
		}
	}
}

// answers reports whether the master still accepts mux connections.
func (m *Master) answers() bool { return probeSocket(m.sock) == probeAlive }

type probeResult int

const (
	probeAlive probeResult = iota
	probeGone
	probeUnknown
)

// muxHello is the type of the first message an OpenSSH mux master sends on
// every new control connection (mux.c MUX_MSG_HELLO).
const muxHello = 0x00000001

// probeTimeoutLocal bounds one control-socket probe.
const probeTimeoutLocal = 2 * time.Second

// probeSocket connects to the control socket and reads the master's
// hello. A refused or missing socket means the master is gone; a timeout
// is inconclusive (a busy or half-dead master) and never marks it dead.
func probeSocket(sock string) probeResult {
	conn, err := net.DialTimeout("unix", sock, probeTimeoutLocal)
	if err != nil {
		if errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ENOENT) {
			return probeGone
		}
		return probeUnknown
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(probeTimeoutLocal))
	var hdr [8]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			return probeUnknown
		}
		return probeGone
	}
	if binary.BigEndian.Uint32(hdr[4:]) != muxHello {
		return probeUnknown
	}
	return probeAlive
}

// Close asks the master to exit with "ssh -O exit" and removes the control
// directory. A master that already exited (idle ControlPersist timeout, lost
// connection) makes -O exit fail harmlessly. The ControlPersist timeout is
// the backstop if -O exit cannot reach it.
func (m *Master) Close(ctx context.Context) error {
	if m == nil {
		return nil
	}
	m.once.Do(func() {
		if m.stopKeepalive != nil {
			close(m.stopKeepalive)
			<-m.keepaliveDone
		}
		m.closeErr = m.stopWith(ctx, exitTimeout, time.Second)
		unregister(m)
	})
	return m.closeErr
}

func (m *Master) stop() { _ = m.Close(context.Background()) }

func (m *Master) stopWith(ctx context.Context, timeout, grace time.Duration) error {
	var errs []error
	if isSocket(m.sock) {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		var stderr bytes.Buffer
		err := process.Run(ctx, process.Spec{
			Name: m.cfg.program(), Args: m.cfg.exitArgs(m.sock), Env: m.cfg.Env,
			Stderr: &stderr, GracePeriod: grace,
		})
		cancel()
		// "Control socket connect" means no master answers (it died and
		// left a stale socket): there is nothing left to stop.
		if err != nil && isSocket(m.sock) && !strings.Contains(stderr.String(), "Control socket connect") {
			errs = append(errs, fmt.Errorf("sshmux: stop master: %w%s", err, firstLineSuffix(stderr.String())))
		}
	}
	if err := os.RemoveAll(m.dir); err != nil {
		errs = append(errs, fmt.Errorf("sshmux: remove control directory: %w", err))
	}
	return errors.Join(errs...)
}

// Every master that may be running, so a second interrupt can stop them
// without waiting for the deferred cleanup it cut short.
var live struct {
	sync.Mutex
	set map[*Master]struct{}
}

func register(m *Master) {
	live.Lock()
	defer live.Unlock()
	if live.set == nil {
		live.set = map[*Master]struct{}{}
	}
	live.set[m] = struct{}{}
}

func unregister(m *Master) {
	live.Lock()
	defer live.Unlock()
	delete(live.set, m)
}

// EmergencyTimeout bounds CloseAllNow: each "ssh -O exit" gets this long,
// and they run in parallel.
const EmergencyTimeout = 2 * time.Second

// CloseAllNow stops every running master with "ssh -O exit" bounded by
// timeout and removes its control directory, without waiting for a Close
// already in progress. It is for a process about to die (a second SIGINT,
// SIGTERM, or SIGHUP): a master it cannot reach ends after ControlPersist.
func CloseAllNow(timeout time.Duration) {
	live.Lock()
	ms := make([]*Master, 0, len(live.set))
	for m := range live.set {
		ms = append(ms, m)
	}
	live.Unlock()
	var wg sync.WaitGroup
	for _, m := range ms {
		wg.Add(1)
		go func(m *Master) {
			defer wg.Done()
			m.dead.Store(true)
			_ = m.stopWith(context.Background(), timeout, 200*time.Millisecond)
		}(m)
	}
	wg.Wait()
}

// staleAge is how old a control directory without a socket must be before
// sweepStale treats it as abandoned. A directory without a socket also
// belongs to a CatSync still authenticating its master, which can take as
// long as the user needs to type a password.
const staleAge = time.Hour

// sweepStale removes control directories that a CatSync killed with
// SIGKILL (or a second signal during a slow cleanup) left in base. Only
// directories this user owns, with mode 0700, named catsync-*, holding
// nothing but "m" and "master.log", are candidates; one is removed when
// its socket refuses connections (the master is gone), or when it has no
// socket and is older than staleAge. A live master's directory is never
// touched. Errors are ignored: the sweep is housekeeping.
func sweepStale(base string) {
	ents, err := os.ReadDir(base)
	if err != nil {
		return
	}
	uid := os.Getuid()
	for _, ent := range ents {
		if !strings.HasPrefix(ent.Name(), "catsync-") {
			continue
		}
		dir := filepath.Join(base, ent.Name())
		fi, err := os.Lstat(dir)
		if err != nil || !fi.IsDir() || fi.Mode().Perm() != 0o700 {
			continue
		}
		if st, ok := fi.Sys().(*syscall.Stat_t); !ok || int(st.Uid) != uid {
			continue
		}
		if staleControlDir(dir, fi.ModTime()) {
			_ = os.RemoveAll(dir)
		}
	}
}

func staleControlDir(dir string, mtime time.Time) bool {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	hasSock := false
	for _, e := range ents {
		switch e.Name() {
		case "m":
			hasSock = true
		case "master.log":
		default:
			return false
		}
	}
	sock := filepath.Join(dir, "m")
	if hasSock {
		return isSocket(sock) && probeSocket(sock) == probeGone
	}
	return time.Since(mtime) > staleAge
}

// defaultBaseDir prefers /tmp: a deep TMPDIR (macOS uses
// /var/folders/.../T/) can push the socket past the sun_path limit.
func defaultBaseDir() string {
	if fi, err := os.Stat("/tmp"); err == nil && fi.IsDir() {
		return "/tmp"
	}
	return os.TempDir()
}

// makeControlDir creates a fresh owner-only directory and verifies it is a
// real directory owned by this user with mode 0700, so no other local user
// can reach the control socket.
func makeControlDir(base string) (string, error) {
	if base == "" {
		base = defaultBaseDir()
	}
	return checkControlDir(os.MkdirTemp(base, "catsync-"))
}

// checkControlDir restricts and verifies a freshly created directory.
func checkControlDir(dir string, err error) (string, error) {
	if err != nil {
		return "", fmt.Errorf("sshmux: create control directory: %w", err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		_ = os.RemoveAll(dir)
		return "", fmt.Errorf("sshmux: restrict control directory: %w", err)
	}
	return verifyControlDir(dir)
}

// verifyControlDir checks that dir is a real directory, mode 0700, owned
// by this user, and removes it otherwise.
func verifyControlDir(dir string) (string, error) {
	fi, err := os.Lstat(dir)
	if err != nil {
		_ = os.RemoveAll(dir)
		return "", fmt.Errorf("sshmux: inspect control directory: %w", err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !fi.IsDir() || fi.Mode().Perm() != 0o700 || !ok || int(st.Uid) != os.Getuid() {
		_ = os.RemoveAll(dir)
		return "", fmt.Errorf("sshmux: control directory %q is not a private directory", dir)
	}
	return dir, nil
}

func isSocket(p string) bool {
	fi, err := os.Lstat(p)
	return err == nil && fi.Mode()&os.ModeSocket != 0
}

func readBounded(f *os.File) string {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return ""
	}
	b, _ := io.ReadAll(io.LimitReader(f, stderrLimit))
	return string(b)
}
