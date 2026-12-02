//go:build unix

package mockexec

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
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

// sshInvocation is the parsed option prefix of an ssh argv.
type sshInvocation struct {
	opts     map[string]string // -o key (lowercased) -> value
	master   bool              // -N with ControlMaster=yes and -f
	control  string            // -O command
	fork     bool
	noRemote bool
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
// stop and fails like OpenSSH when no master answers. Other invocations are
// not handled.
func sshMuxEmulation(args []string) (int, bool) {
	inv := parseSSHOptions(args)
	path := inv.opts["controlpath"]
	switch {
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
	}
	return 0, false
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

// runMuxMaster is the background master: it serves the control socket until
// asked to exit, or until it has been idle for its ControlPersist timeout
// (capped by muxMasterMaxLife).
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
	for {
		_ = ul.SetDeadline(time.Now().Add(idle))
		conn, err := ul.Accept()
		if err != nil {
			_ = ul.Close()
			return 0
		}
		line, _ := bufio.NewReader(conn).ReadString('\n')
		switch strings.TrimSpace(line) {
		case "exit":
			_, _ = fmt.Fprintln(conn, "Exit request sent.")
			_ = conn.Close()
			_ = ul.Close()
			return 0
		default:
			_, _ = fmt.Fprintf(conn, "Master running (pid=%d)\n", os.Getpid())
			_ = conn.Close()
		}
	}
}

// muxControl implements "ssh -O check|exit" against the emulated master.
func muxControl(path, command string) int {
	conn, err := net.DialTimeout("unix", path, 5*time.Second)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Control socket connect(%s): %v\n", path, err)
		return 255
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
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
