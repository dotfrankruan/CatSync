//go:build unix

package sshmux

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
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
func Start(ctx context.Context, cfg Config) (*Master, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	dir, err := makeControlDir(cfg.BaseDir)
	if err != nil {
		return nil, err
	}
	m := &Master{cfg: cfg, dir: dir, sock: filepath.Join(dir, "m")}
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
		return nil, errors.New("sshmux: ssh exited without creating a control socket (not OpenSSH, or multiplexing disabled by the server)")
	}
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

// Close asks the master to exit with "ssh -O exit" and removes the control
// directory. A master that already exited (idle ControlPersist timeout, lost
// connection) makes -O exit fail harmlessly. The ControlPersist timeout is
// the backstop if -O exit cannot reach it.
func (m *Master) Close(ctx context.Context) error {
	if m == nil {
		return nil
	}
	m.once.Do(func() {
		m.closeErr = m.stopWith(ctx)
	})
	return m.closeErr
}

func (m *Master) stop() { _ = m.Close(context.Background()) }

func (m *Master) stopWith(ctx context.Context) error {
	var errs []error
	if isSocket(m.sock) {
		ctx, cancel := context.WithTimeout(ctx, exitTimeout)
		var stderr bytes.Buffer
		err := process.Run(ctx, process.Spec{
			Name: m.cfg.program(), Args: m.cfg.exitArgs(m.sock), Env: m.cfg.Env,
			Stderr: &stderr, GracePeriod: time.Second,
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
	dir, err := os.MkdirTemp(base, "catsync-")
	if err != nil {
		return "", fmt.Errorf("sshmux: create control directory: %w", err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		_ = os.RemoveAll(dir)
		return "", fmt.Errorf("sshmux: restrict control directory: %w", err)
	}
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

func firstLineSuffix(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	if s == "" {
		return ""
	}
	return " (" + strings.TrimSpace(s) + ")"
}
