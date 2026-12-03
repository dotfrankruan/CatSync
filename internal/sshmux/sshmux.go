// Package sshmux manages one private OpenSSH connection-multiplexing master
// per run, so CatSync's short auxiliary ssh commands (manifest, mkdir,
// destination-root check, touch, test -ef, source identity, remote hashing)
// reuse a single authenticated connection instead of each doing a full TCP
// connect, key exchange, and authentication.
//
// The parallel data streams (ssh -s sftp sessions and rsync's -e ssh) never
// use the master: multiplexing them onto one TCP connection would make every
// stream share one congestion window and the SSH channel windows of one
// connection, which defeats multi-stream throughput. With ModeAuto they pass
// StreamOptions, an explicit opt-out. Callers use Probe (ssh -G) first and
// fall back to ModeOff when ssh_config already gives the host a ControlPath,
// so a user's own master is never overridden. ModeOff adds no multiplexing
// options anywhere, so ssh_config alone decides, exactly as before this
// package existed.
//
// Auxiliary commands built with Master.ClientOptions must run through
// Master.Run, which bounds concurrent mux sessions and recovers from
// refused sessions and dead masters (aux.go).
//
// Multiplexing is Unix-only: Windows OpenSSH does not implement
// ControlMaster, so on Windows Supported reports false, Start returns
// ErrUnsupported, and StreamOptions returns nil.
package sshmux

import (
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

// Mode values accepted by --ssh-mux.
const (
	// ModeAuto starts a private master for auxiliary commands and opts
	// data streams out of multiplexing. It is the CLI default.
	ModeAuto = "auto"
	// ModeOff disables both: CatSync passes no ControlMaster/ControlPath
	// options and ssh_config alone decides.
	ModeOff = "off"
)

// ValidMode reports whether s is a mode value.
func ValidMode(s string) bool { return s == ModeAuto || s == ModeOff }

// ErrUnsupported reports a platform without OpenSSH connection
// multiplexing (Windows).
var ErrUnsupported = errors.New("sshmux: ssh connection multiplexing is not supported on this platform")

// DefaultPersist is the master's ControlPersist idle timeout: the
// backstop that ends a master CatSync could not stop with "ssh -O exit"
// (SIGKILL, a crash). OpenSSH counts it only while no mux client is
// connected, so during a run Master keeps it from expiring with a local
// control-socket probe every KeepaliveInterval. After CatSync dies, the
// master and its authenticated socket outlive it by at most this long.
const DefaultPersist = 60 * time.Second

// KeepaliveInterval is how often a running Master probes its control
// socket. Each probe is a local connect that reads the master's hello; it
// resets the ControlPersist idle timer (any mux client channel counts as
// open in OpenSSH's channel_still_open) and detects a master that exited.
// It sends nothing over the network. It is a third of DefaultPersist, so
// two probes can be delayed before the master could time out.
const KeepaliveInterval = DefaultPersist / 3

// DefaultMaxClients bounds the auxiliary commands that use the master at
// the same time. Every one is a session channel on the master's single
// connection, and sshd's MaxSessions (default 10, set to 2 by some
// hardening guides, and counted per connection) caps them together. Two
// stays within the common hardened value, and the commands are short
// (touch, test -ef, find, mkdir -p), so more in flight would save little.
// Commands beyond the cap wait for a slot; they never connect on their own.
const DefaultMaxClients = 2

// DefaultConnectTimeout is the ConnectTimeout, in seconds, added to the
// master argv only, and only when ssh -G reports none for the host. It
// bounds the TCP connect and the SSH banner exchange, so a blackholed host
// costs at most this long before the direct commands report the real
// error. It does not bound authentication, so typing a password or
// touching a hardware key is never cut short.
const DefaultConnectTimeout = 30

// Keepalive settings for the master only. A master whose TCP connection
// silently died would otherwise accept mux requests and stall them until
// TCP keepalive gives up (hours). With these, a dead master exits within
// about 45 seconds and later commands fall back to direct connections.
const (
	serverAliveInterval = 15
	serverAliveCountMax = 3
)

// maxControlPath bounds the control socket path. sun_path holds 104 bytes
// on macOS/BSD (108 on Linux) including the NUL, and OpenSSH first binds a
// temporary name of the ControlPath plus a 17-byte ".XXXXXXXXXXXXXXXX"
// suffix before linking it into place.
const maxControlPath = 103 - 17

// StreamOptions returns the ssh options every parallel data stream (SFTP
// session or rsync -e transport) carries for mode: an explicit opt-out
// with ModeAuto on a supported platform, nothing otherwise. The tokens
// contain no whitespace, so they survive rsync's -e word splitting.
func StreamOptions(mode string) []string {
	if mode != ModeAuto || !Supported() {
		return nil
	}
	return []string{"-o", "ControlMaster=no", "-o", "ControlPath=none"}
}

// Config describes the one remote endpoint a master serves.
type Config struct {
	// Program is the ssh executable; empty means "ssh".
	Program string
	// User and Host select the endpoint. Only [user@]host reaches argv.
	User string
	Host string
	// Port is an explicit SSH port; zero leaves it to ssh_config.
	Port int
	// IPv6 adds -6.
	IPv6 bool
	// Env lists environment additions for the ssh processes.
	Env []string
	// Stderr receives the master's diagnostics after it started (or
	// failed to); nil discards them.
	Stderr io.Writer
	// BaseDir overrides where the private control directory is created
	// (tests). Empty selects /tmp when usable, else os.TempDir.
	BaseDir string
	// Persist overrides DefaultPersist; non-positive selects the default.
	Persist time.Duration
	// Keepalive overrides KeepaliveInterval (tests); non-positive selects
	// Persist/3.
	Keepalive time.Duration
	// MaxClients overrides DefaultMaxClients; non-positive selects the
	// default.
	MaxClients int
	// ConnectTimeout adds -o ConnectTimeout=N (seconds) to the master
	// argv; zero adds nothing, so ssh_config decides.
	ConnectTimeout int
	// Warn receives one-line notices about connection sharing ending
	// during the run (master exited, sessions refused); nil drops them.
	// It is called at most once per Master.
	Warn func(msg string)
}

func (c Config) program() string {
	if c.Program == "" {
		return "ssh"
	}
	return c.Program
}

func (c Config) who() string {
	if c.User != "" {
		return c.User + "@" + c.Host
	}
	return c.Host
}

func (c Config) validate() error {
	if strings.ContainsRune(c.program(), 0) {
		return errors.New("sshmux: ssh program contains a NUL byte")
	}
	if c.Host == "" {
		return errors.New("sshmux: host is empty")
	}
	if strings.ContainsRune(c.Host, 0) || strings.ContainsRune(c.User, 0) {
		return errors.New("sshmux: endpoint contains a NUL byte")
	}
	if strings.HasPrefix(c.Host, "-") || strings.HasPrefix(c.User, "-") {
		return errors.New("sshmux: endpoint must not begin with '-'")
	}
	if c.Port < 0 || c.Port > 65535 {
		return fmt.Errorf("sshmux: ssh port %d is outside 1..65535", c.Port)
	}
	return nil
}

// leadingArgs renders the address-family and port options shared by every
// ssh invocation CatSync builds: [-6] [-p N].
func (c Config) leadingArgs() []string {
	var args []string
	if c.IPv6 {
		args = append(args, "-6")
	}
	if c.Port != 0 {
		args = append(args, "-p", strconv.Itoa(c.Port))
	}
	return args
}

// masterArgs is the argv (after the program) that starts the master:
// authenticate, create the control socket, fork to the background (-f), and
// run no remote command (-N). Command-line -o options take precedence over
// ssh_config, so a user's own ControlMaster/ControlPath/ControlPersist for
// the host cannot redirect CatSync's private socket.
func (c Config) masterArgs(sock string) []string {
	args := c.leadingArgs()
	args = append(args,
		"-o", "ControlMaster=yes",
		"-o", "ControlPath="+sock,
		"-o", "ControlPersist="+strconv.Itoa(int(c.persist()/time.Second)),
		"-o", "ServerAliveInterval="+strconv.Itoa(serverAliveInterval),
		"-o", "ServerAliveCountMax="+strconv.Itoa(serverAliveCountMax))
	if c.ConnectTimeout > 0 {
		args = append(args, "-o", "ConnectTimeout="+strconv.Itoa(c.ConnectTimeout))
	}
	return append(args, "-N", "-f", c.who())
}

func (c Config) persist() time.Duration {
	if c.Persist <= 0 {
		return DefaultPersist
	}
	return c.Persist
}

func (c Config) keepalive() time.Duration {
	if c.Keepalive > 0 {
		return c.Keepalive
	}
	return c.persist() / 3
}

func (c Config) maxClients() int {
	if c.MaxClients <= 0 {
		return DefaultMaxClients
	}
	return c.MaxClients
}

// exitArgs is the argv (after the program) that asks the master to exit.
func (c Config) exitArgs(sock string) []string {
	args := c.leadingArgs()
	return append(args, "-o", "ControlPath="+sock, "-O", "exit", c.who())
}

// clientOptions are the options of one auxiliary command: use the master
// when its socket answers, never become a master. When the socket is
// missing or refuses connections (the master exited or died), or the
// master's session request fails, OpenSSH itself falls back to a normal
// direct connection (mux.c muxclient returns -1 and ssh.c connects).
// Master.Run adds the cases OpenSSH does not cover; see aux.go.
func clientOptions(sock string) []string {
	return []string{"-o", "ControlMaster=no", "-o", "ControlPath=" + sock}
}

// validControlPath rejects paths ssh would mangle: ControlPath expands '%'
// tokens and a leading '~', and -o values end at whitespace.
func validControlPath(p string) error {
	if len(p) > maxControlPath {
		return fmt.Errorf("sshmux: control socket path %q is %d bytes, longer than the %d-byte limit", p, len(p), maxControlPath)
	}
	for i := 0; i < len(p); i++ {
		b := p[i]
		switch {
		case b >= 'a' && b <= 'z', b >= 'A' && b <= 'Z', b >= '0' && b <= '9':
		case b == '/' || b == '.' || b == '_' || b == '-':
		default:
			return fmt.Errorf("sshmux: control socket path %q contains %q, which ssh would interpret", p, b)
		}
	}
	if !strings.HasPrefix(p, "/") {
		return fmt.Errorf("sshmux: control socket path %q is not absolute", p)
	}
	return nil
}

// firstLineSuffix renders the first line of ssh diagnostics as " (line)".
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
