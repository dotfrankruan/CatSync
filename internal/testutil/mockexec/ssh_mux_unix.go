//go:build unix

package mockexec

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// EnvMuxFail makes the mock ssh fail a multiplexing master start (exit 255
// with an OpenSSH-like message) instead of starting the emulated master.
const EnvMuxFail = "MOCKEXEC_SSH_MUX_FAIL"

// EnvMuxNoSocket makes the mock master start "succeed" (exit 0) without
// creating a control socket, like an ssh that ignores ControlMaster.
const EnvMuxNoSocket = "MOCKEXEC_SSH_MUX_NOSOCKET"

// EnvMuxStartSleepMS delays a master start before it authenticates, so
// tests can cancel a start in progress.
const EnvMuxStartSleepMS = "MOCKEXEC_SSH_MUX_START_SLEEP_MS"

// EnvMuxPidDir is a directory the emulated master writes master-<pid>.pid
// into, so tests can prove the background master is gone after cleanup.
const EnvMuxPidDir = "MOCKEXEC_SSH_MUX_PID_DIR"

// EnvMuxMaxSessions emulates sshd's MaxSessions on the master's connection:
// a mux session request beyond this many open sessions is refused the way
// OpenSSH's master answers it (MUX_S_FAILURE "Session open refused by
// peer"). Zero or unset means unlimited.
const EnvMuxMaxSessions = "MOCKEXEC_SSH_MUX_MAX_SESSIONS"

// EnvMuxRefuseFatal makes a refused mux client exit 255 after printing the
// refusal, instead of falling back to a direct connection as OpenSSH's
// muxclient() does. It emulates the mux client paths that are fatal.
const EnvMuxRefuseFatal = "MOCKEXEC_SSH_MUX_REFUSE_FATAL"

// EnvMuxHoldMS keeps each mux session open this long before the command
// runs, so concurrent auxiliary commands overlap deterministically.
const EnvMuxHoldMS = "MOCKEXEC_SSH_MUX_HOLD_MS"

// EnvMuxStats is a file that records mux events, one per line: "open N"
// (a session opened with N now open), "refused", and "direct-after-refusal"
// (a refused client fell back to a direct connection).
const EnvMuxStats = "MOCKEXEC_SSH_MUX_STATS"

// EnvSSHConfigDump replaces the "ssh -G" output (default "controlmaster
// false\nconnecttimeout none\n"); EnvSSHConfigDumpFail makes -G fail.
const (
	EnvSSHConfigDump     = "MOCKEXEC_SSH_G_OUTPUT"
	EnvSSHConfigDumpFail = "MOCKEXEC_SSH_G_FAIL"
)

// roleMuxMaster selects the background master role of the helper.
const roleMuxMaster = "mux-master"

// envMuxPath and envMuxPersist configure the background master.
const (
	envMuxPath    = "MOCKEXEC_MUX_PATH"
	envMuxPersist = "MOCKEXEC_MUX_PERSIST"
)

// muxMasterMaxLife caps the emulated master's idle lifetime regardless of
// ControlPersist, so a failing test cannot leave helpers behind for long.
const muxMasterMaxLife = 30 * time.Second

// muxHello is what the emulated master sends first on every control
// connection, framed like OpenSSH's MUX_MSG_HELLO: length 8, type 1,
// protocol version 4.
var muxHello = []byte{0, 0, 0, 8, 0, 0, 0, 1, 0, 0, 0, 4}

// sshInvocation is the parsed option prefix of an ssh argv.
type sshInvocation struct {
	opts       map[string]string // -o key (lowercased) -> value
	master     bool              // -N with ControlMaster=yes and -f
	control    string            // -O command
	fork       bool
	noRemote   bool
	dumpConfig bool // -G
}

func parseSSHOptions(args []string) sshInvocation {
	inv := sshInvocation{opts: map[string]string{}}
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "-o":
			if i+1 < len(args) {
				k, v, _ := strings.Cut(args[i+1], "=")
				inv.opts[strings.ToLower(k)] = v
				i++
			}
		case "-O":
			if i+1 < len(args) {
				inv.control = args[i+1]
				i++
			}
		case "-p":
			i++
		case "-f":
			inv.fork = true
		case "-N":
			inv.noRemote = true
		case "-G":
			inv.dumpConfig = true
		case "-6", "-T", "-s", "-M":
		default:
			i = len(args)
		}
	}
	inv.master = inv.fork && inv.noRemote && strings.EqualFold(inv.opts["controlmaster"], "yes")
	return inv
}

// sshMuxEmulation answers OpenSSH multiplexing control invocations: a
// master start (-o ControlMaster=yes ... -N -f) spawns a detached background
// helper that listens on the ControlPath socket and returns once it is
// ready, like ssh -f after authentication; "-O exit" asks that helper to
// stop and fails like OpenSSH when no master answers; "-G" prints a config
// dump. A client invocation with a real ControlPath asks the master for a
// session first (see muxClientSession) and is otherwise not handled.
func sshMuxEmulation(args []string) (int, bool) {
	inv := parseSSHOptions(args)
	path := inv.opts["controlpath"]
	switch {
	case inv.dumpConfig:
		return dumpConfig(), true
	case inv.master:
		if ms, err := strconv.Atoi(os.Getenv(EnvMuxStartSleepMS)); err == nil && ms > 0 {
			time.Sleep(time.Duration(ms) * time.Millisecond)
		}
		if os.Getenv(EnvMuxFail) != "" {
			fmt.Fprintln(os.Stderr, "ssh: connect to host mock port 22: Connection refused")
			return 255, true
		}
		if os.Getenv(EnvMuxNoSocket) != "" {
			return 0, true
		}
		return startMuxMaster(path, inv.opts["controlpersist"]), true
	case inv.control != "":
		return muxControl(path, inv.control), true
	case path != "" && !strings.EqualFold(path, "none"):
		if code, fatal := muxClientSession(path); fatal {
			return code, true
		}
	}
	return 0, false
}

func dumpConfig() int {
	if os.Getenv(EnvSSHConfigDumpFail) != "" {
		fmt.Fprintln(os.Stderr, "ssh: illegal option -- G")
		return 255
	}
	out, ok := os.LookupEnv(EnvSSHConfigDump)
	if !ok {
		out = "user mock\ncontrolmaster false\nconnecttimeout none\n"
	}
	fmt.Print(out)
	return 0
}

// muxClientSession emulates the mux client side of OpenSSH for an
// auxiliary command: a socket that refuses connections is reported like
// OpenSSH with ControlMaster=no and the command connects directly; a
// refused session request is reported like mux_client_request_session and
// then falls back to a direct connection (or exits 255 with
// EnvMuxRefuseFatal). fatal reports that the invocation must exit with code.
func muxClientSession(path string) (code int, fatal bool) {
	conn, err := net.DialTimeout("unix", path, 5*time.Second)
	if err != nil {
		if !errors.Is(err, syscall.ENOENT) {
			fmt.Fprintf(os.Stderr, "Control socket connect(%s): %s\n", path, connectErrText(err))
		}
		return 0, false
	}
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	hello := make([]byte, len(muxHello))
	if _, err := io.ReadFull(conn, hello); err != nil {
		fmt.Fprintln(os.Stderr, "muxclient: master hello exchange failed")
		_ = conn.Close()
		return 0, false
	}
	if _, err := fmt.Fprintln(conn, "session"); err != nil {
		fmt.Fprintf(os.Stderr, "mux_client_request_session: write packet: %v\n", err)
		return 255, true
	}
	reply, _ := bufio.NewReader(conn).ReadString('\n')
	if strings.TrimSpace(reply) != "ok" {
		_ = conn.Close()
		fmt.Fprintln(os.Stderr, "mux_client_request_session: session request failed: Session open refused by peer")
		if os.Getenv(EnvMuxRefuseFatal) != "" {
			return 255, true
		}
		statEvent("direct-after-refusal")
		return 0, false
	}
	holdUntilExit(conn)
	servedByMaster = true
	if ms, err := strconv.Atoi(os.Getenv(EnvMuxHoldMS)); err == nil && ms > 0 {
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
	return 0, false
}

// holdUntilExit keeps an open mux session for the rest of the process: a
// duplicate of the socket descriptor (close-on-exec, outside the garbage
// collector's reach) stays open until exit, so the master sees the session
// end when the command does.
func holdUntilExit(conn net.Conn) {
	if uc, ok := conn.(*net.UnixConn); ok {
		if raw, err := uc.SyscallConn(); err == nil {
			_ = raw.Control(func(fd uintptr) {
				if nfd, err := syscall.Dup(int(fd)); err == nil {
					syscall.CloseOnExec(nfd)
				}
			})
		}
	}
	_ = conn.Close()
}

// servedByMaster is set once this invocation's command runs as a session
// on an emulated master. Such a command makes no login, so the ssh
// emulation leaves it out of EnvSSHLoginLog. Each mock ssh invocation is
// its own process, so a package variable is per invocation.
var servedByMaster bool

func connectErrText(err error) string {
	if errors.Is(err, syscall.ECONNREFUSED) {
		return "Connection refused"
	}
	return err.Error()
}

func statEvent(event string) {
	path := os.Getenv(EnvMuxStats)
	if path == "" {
		return
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return
	}
	_, _ = fmt.Fprintln(f, event)
	_ = f.Close()
}

func startMuxMaster(path, persist string) int {
	exe, err := os.Executable()
	if err != nil {
		fmt.Fprintf(os.Stderr, "mockexec: locate executable: %v\n", err)
		return 255
	}
	cmd := exec.Command(exe)
	cmd.Env = append(os.Environ(), EnvRole+"="+roleMuxMaster, envMuxPath+"="+path, envMuxPersist+"="+persist)
	// Like daemon(3) in ssh -f: a new session, no inherited stdio.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "mockexec: start master: %v\n", err)
		return 255
	}
	go func() { _ = cmd.Wait() }()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if fi, err := os.Lstat(path); err == nil && fi.Mode()&os.ModeSocket != 0 {
			return 0
		}
		time.Sleep(5 * time.Millisecond)
	}
	fmt.Fprintln(os.Stderr, "mockexec: master did not create its control socket")
	return 255
}

// muxMaster is the emulated master's state.
type muxMaster struct {
	mu          sync.Mutex
	clients     int // open control connections (any kind)
	sessions    int // open sessions
	maxSessions int
	lastIdle    time.Time
}

// runMuxMaster is the background master: it serves the control socket until
// asked to exit, or until no client has been connected for its
// ControlPersist timeout (capped by muxMasterMaxLife), like OpenSSH.
func runMuxMaster() int {
	path := os.Getenv(envMuxPath)
	idle := muxMasterMaxLife
	if n, err := strconv.Atoi(os.Getenv(envMuxPersist)); err == nil && n > 0 && time.Duration(n)*time.Second < idle {
		idle = time.Duration(n) * time.Second
	}
	ln, err := net.Listen("unix", path)
	if err != nil {
		return 255
	}
	ul := ln.(*net.UnixListener)
	if dir := os.Getenv(EnvMuxPidDir); dir != "" {
		_ = os.WriteFile(filepath.Join(dir, "master-"+strconv.Itoa(os.Getpid())+".pid"), []byte(strconv.Itoa(os.Getpid())), 0o600)
	}
	m := &muxMaster{lastIdle: time.Now()}
	m.maxSessions, _ = strconv.Atoi(os.Getenv(EnvMuxMaxSessions))
	exit := make(chan struct{})
	var exitOnce sync.Once
	go func() {
		t := time.NewTicker(20 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-exit:
				return
			case <-t.C:
				m.mu.Lock()
				expired := m.clients == 0 && time.Since(m.lastIdle) > idle
				m.mu.Unlock()
				if expired {
					exitOnce.Do(func() { close(exit) })
					return
				}
			}
		}
	}()
	go func() {
		<-exit
		_ = ul.Close()
	}()
	for {
		conn, err := ul.Accept()
		if err != nil {
			return 0
		}
		m.mu.Lock()
		m.clients++
		m.mu.Unlock()
		go func() {
			defer func() {
				m.mu.Lock()
				m.clients--
				if m.clients == 0 {
					m.lastIdle = time.Now()
				}
				m.mu.Unlock()
				_ = conn.Close()
			}()
			if m.serve(conn) {
				exitOnce.Do(func() { close(exit) })
			}
		}()
	}
}

// serve handles one control connection and reports whether the master
// must exit.
func (m *muxMaster) serve(conn net.Conn) (exit bool) {
	if _, err := conn.Write(muxHello); err != nil {
		return false
	}
	br := bufio.NewReader(conn)
	line, err := br.ReadString('\n')
	if err != nil {
		return false
	}
	switch strings.TrimSpace(line) {
	case "exit":
		_, _ = fmt.Fprintln(conn, "Exit request sent.")
		return true
	case "session":
		m.mu.Lock()
		if m.maxSessions > 0 && m.sessions >= m.maxSessions {
			m.mu.Unlock()
			statEvent("refused")
			_, _ = fmt.Fprintln(conn, "refused")
			return false
		}
		m.sessions++
		statEvent("open " + strconv.Itoa(m.sessions))
		m.mu.Unlock()
		_, _ = fmt.Fprintln(conn, "ok")
		_, _ = io.Copy(io.Discard, br)
		m.mu.Lock()
		m.sessions--
		m.mu.Unlock()
		return false
	default:
		_, _ = fmt.Fprintf(conn, "Master running (pid=%d)\n", os.Getpid())
		return false
	}
}

// muxControl implements "ssh -O check|exit" against the emulated master.
func muxControl(path, command string) int {
	conn, err := net.DialTimeout("unix", path, 5*time.Second)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Control socket connect(%s): %s\n", path, connectErrText(err))
		return 255
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	hello := make([]byte, len(muxHello))
	if _, err := io.ReadFull(conn, hello); err != nil || binary.BigEndian.Uint32(hello[4:8]) != 1 {
		fmt.Fprintln(os.Stderr, "muxclient: master hello exchange failed")
		return 255
	}
	if _, err := fmt.Fprintln(conn, command); err != nil {
		return 255
	}
	reply, _ := bufio.NewReader(conn).ReadString('\n')
	fmt.Fprint(os.Stderr, reply)
	return 0
}

// runPlatformRole dispatches the Unix-only helper roles.
func runPlatformRole(role string) (int, bool) {
	if role == roleMuxMaster {
		return runMuxMaster(), true
	}
	return 0, false
}
