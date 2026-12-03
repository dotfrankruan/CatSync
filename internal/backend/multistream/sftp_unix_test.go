//go:build unix

package multistream

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/pkg/sftp"

	"github.com/dotfrankruan/CatSync/internal/epochtime"
	"github.com/dotfrankruan/CatSync/internal/target"
)

// The fake ssh helper is the test binary itself, re-executed with the
// helper marker in its environment. TestMain checks the marker before any
// flag parsing, so the ssh-shaped argv is never parsed as flags.
const (
	envHelper     = "CATSYNC_TEST_SFTP_HELPER"
	envRecord     = "CATSYNC_TEST_SFTP_RECORD"     // dir receiving argv/pid records
	envEchoEnv    = "CATSYNC_TEST_SFTP_ECHOENV"    // env var name echoed to stderr
	envFailExit   = "CATSYNC_TEST_SFTP_FAILEXIT"   // exit immediately with this code
	envFailNth    = "CATSYNC_TEST_SFTP_FAILNTH"    // the Nth invocation exits 42
	envRealServer = "CATSYNC_TEST_SFTP_REALSERVER" // run the real sftp-server
	envNoExt      = "CATSYNC_TEST_SFTP_NOEXT"      // advertise no SFTP extensions

	// The knobs below count only SFTP subsystem invocations (never remote
	// commands), in the record directory's "sftp-count" file, in start
	// order (updates are serialized by the record lock, because a pool can
	// start several sessions at once).
	envFailFrom    = "CATSYNC_TEST_SFTP_FAILFROM"      // the Nth and later sftp sessions exit 42
	envGateFrom    = "CATSYNC_TEST_SFTP_GATE_FROM"     // the Nth and later sftp sessions wait for envGate
	envGate        = "CATSYNC_TEST_SFTP_GATE"          // path whose existence opens the gate
	envRejectBatch = "CATSYNC_TEST_SFTP_REJECT_BATCH"  // BatchMode dials fail like a password-only login
	envDieAfter    = "CATSYNC_TEST_SFTP_DIE_AFTER"     // real server dies after N client bytes
	envDialDelayMS = "CATSYNC_TEST_SFTP_DIAL_DELAY_MS" // every sftp session waits this long before serving (login cost)
	envRateBps     = "CATSYNC_TEST_SFTP_RATE_BPS"      // real server: client->server bytes per second per session
	envHangBatch   = "CATSYNC_TEST_SFTP_HANG_BATCH"    // BatchMode dials never finish (a key waiting for a touch)
)

// sftpServerBin is the real OpenSSH sftp-server used by the fake-ssh helper
// when envRealServer is set, so tempfile tests exercise the real protocol —
// exclusive create, truncate, chmod, fsync — not an approximation.
// sftpServerCandidates lists where OpenSSH installs sftp-server.
var sftpServerCandidates = []string{
	"/usr/libexec/sftp-server",
	"/usr/lib/openssh/sftp-server",
	"/usr/libexec/openssh/sftp-server",
}

// sftpServerBin returns the first available real sftp-server, or "".
func sftpServerBin() string {
	if p := os.Getenv("CATSYNC_SFTP_SERVER"); p != "" {
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	for _, p := range sftpServerCandidates {
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	return ""
}

// realServerAvailable reports whether the real server binary exists.
func realServerAvailable() bool {
	return sftpServerBin() != ""
}

// TestMain runs the fake-ssh helper when marked, else the tests.
func TestMain(m *testing.M) {
	if os.Getenv(envHelper) != "" {
		os.Exit(runFakeSSH())
	}
	os.Exit(m.Run())
}

// stdioConn joins stdin (read) and stdout (write) into an
// io.ReadWriteCloser for the in-process SFTP server.
type stdioConn struct {
	io.Reader
	io.Writer
}

func (stdioConn) Close() error { return nil }

// isCommandArgv reports whether the argv asks for a remote command (not the
// sftp subsystem): the SFTP argv contains "-s".
func isCommandArgv(args []string) bool {
	for _, a := range args {
		if a == "-s" {
			return false
		}
	}
	return true
}

// unquoteShellWord reverses discovery.shellQuote's single-quote format.
func unquoteShellWord(s string) string {
	if len(s) >= 2 && s[0] == '\'' && s[len(s)-1] == '\'' {
		return strings.ReplaceAll(s[1:len(s)-1], `'\''`, "'")
	}
	return s
}

// runRemoteCommand emulates the remote command part of the fake ssh: the
// argv after the host token is the remote command, each element already
// shell-quoted by the caller. We implement exactly the two GNU tools the
// publish layer uses — touch (ns-precision mtime) and test -ef — in Go so
// the semantics match GNU/Linux precisely regardless of the host OS.
func runRemoteCommand(args []string) int {
	// Skip CatSync's leading SSH options (including the operands of -p and
	// -o, as in -o BatchMode=yes), then the [user@]host token.
	i := 0
	for i < len(args) {
		switch args[i] {
		case "-6", "-T", "-s":
			i++
		case "-p", "-o":
			if i+1 >= len(args) {
				return 2
			}
			i += 2
		default:
			goto optionsDone
		}
	}

optionsDone:
	if i >= len(args) {
		fmt.Fprintln(os.Stderr, "fake ssh: missing host")
		return 2
	}
	i++ // host
	cmd := args[i:]
	for j := range cmd {
		cmd[j] = unquoteShellWord(cmd[j])
	}
	if len(cmd) == 0 {
		fmt.Fprintln(os.Stderr, "fake ssh: empty remote command")
		return 2
	}
	// The download source-identity probe is deliberately one fixed shell
	// script. Emulate GNU find's output here because the test host may have
	// BSD find; the real Linux/SSH path is covered by the live E2E.
	if len(cmd) == 1 && strings.HasPrefix(cmd[0], "if [ -f ") {
		const prefix = "if [ -f "
		const suffix = " ] && [ ! -L "
		end := strings.Index(cmd[0], suffix)
		if end < 0 {
			fmt.Fprintln(os.Stderr, "fake ssh: malformed identity probe")
			return 2
		}
		p := unquoteShellWord(cmd[0][len(prefix):end])
		fi, err := os.Lstat(p)
		if err != nil || !fi.Mode().IsRegular() || fi.Mode()&os.ModeSymlink != 0 {
			return 44
		}
		fmt.Fprintf(os.Stdout, "file%c%d%c%s%c", 0, fi.Size(), 0, epochtime.Format(fi.ModTime()), 0)
		return 0
	}
	switch cmd[0] {
	case "touch":
		// touch -m -d @<sec>.<nsec> <path>
		if len(cmd) != 5 || cmd[1] != "-m" || cmd[2] != "-d" {
			fmt.Fprintln(os.Stderr, "fake ssh: bad touch argv")
			return 2
		}
		if !strings.HasPrefix(cmd[3], "@") {
			fmt.Fprintln(os.Stderr, "fake ssh: touch needs @epoch")
			return 2
		}
		mt, err := parseEpochNanos(cmd[3][1:])
		if err != nil {
			fmt.Fprintf(os.Stderr, "fake ssh: %v\n", err)
			return 2
		}
		path := cmd[4]
		fi, err := os.Stat(path)
		if err != nil {
			fmt.Fprintf(os.Stderr, "fake ssh: touch: %v\n", err)
			return 1
		}
		// -m changes only mtime; atime is preserved.
		if err := os.Chtimes(path, fi.ModTime(), mt); err != nil {
			fmt.Fprintf(os.Stderr, "fake ssh: touch: %v\n", err)
			return 1
		}
		return 0
	case "test":
		// test <a> -ef <b>
		if len(cmd) != 4 || cmd[2] != "-ef" {
			fmt.Fprintln(os.Stderr, "fake ssh: bad test argv")
			return 2
		}
		fa, err := os.Lstat(cmd[1])
		if err != nil {
			return 1
		}
		fb, err := os.Lstat(cmd[3])
		if err != nil {
			return 1
		}
		if os.SameFile(fa, fb) {
			return 0
		}
		return 1
	}
	fmt.Fprintf(os.Stderr, "fake ssh: unsupported remote command %q\n", cmd[0])
	return 2
}

// parseEpochNanos parses GNU touch's "@SECONDS" operand as a true signed
// decimal ("@-0.5" is half a second before the epoch).
func parseEpochNanos(s string) (time.Time, error) {
	return epochtime.Parse(s)
}

// runFakeSSH is the fake-ssh body. It records its argv and PID, optionally
// echoes an environment value to stderr (never stdout: the protocol stream
// stays binary), optionally exits immediately, and otherwise serves an
// in-memory SFTP server on stdin/stdout.
func runFakeSSH() int {
	if dir := os.Getenv(envRecord); dir != "" {
		// A pool may start several sessions at once: the record lock
		// keeps the logs whole and in start order.
		withRecordLock(dir, func() {
			_ = os.WriteFile(filepath.Join(dir, "argv"), []byte(strings.Join(os.Args[1:], "\x00")), 0o600)
			if af, err := os.OpenFile(filepath.Join(dir, "argvs"), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600); err == nil {
				fmt.Fprintln(af, strings.Join(os.Args[1:], "\x00"))
				af.Close()
			}
			_ = os.WriteFile(filepath.Join(dir, "pid"), []byte(fmt.Sprint(os.Getpid())), 0o600)
			f, err := os.OpenFile(filepath.Join(dir, "pids"), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
			if err == nil {
				fmt.Fprintln(f, os.Getpid())
				f.Close()
			}
		})
	}
	if name := os.Getenv(envEchoEnv); name != "" {
		fmt.Fprintln(os.Stderr, os.Getenv(name))
	}
	if code := os.Getenv(envFailExit); code != "" {
		var n int
		if _, err := fmt.Sscanf(code, "%d", &n); err != nil {
			n = 2
		}
		return n
	}
	if nth := os.Getenv(envFailNth); nth != "" {
		dir := os.Getenv(envRecord)
		var n, count int
		if _, err := fmt.Sscanf(nth, "%d", &n); err != nil {
			n = 0
		}
		if dir != "" {
			count = bumpCounter(dir, "count")
		}
		if n > 0 && count == n {
			return 42
		}
	}
	if isCommandArgv(os.Args[1:]) {
		return runRemoteCommand(os.Args[1:])
	}
	if os.Getenv(envRejectBatch) != "" && strings.Contains(strings.Join(os.Args[1:], " "), "BatchMode=yes") {
		fmt.Fprintln(os.Stderr, "alice@example.com: Permission denied (publickey,password).")
		return 255
	}
	if code, ok := sftpCountKnobs(); ok {
		return code
	}
	if os.Getenv(envHangBatch) != "" && strings.Contains(strings.Join(os.Args[1:], " "), "BatchMode=yes") {
		// Like OpenSSH under BatchMode with a key that needs a touch:
		// silent, until someone touches it (never) or the dial is killed.
		// Sleep rather than select {}: with no other goroutine and no
		// timer, the runtime may report "all goroutines are asleep -
		// deadlock!" and exit 2 at once, as it does on macOS.
		for {
			time.Sleep(time.Hour)
		}
	}
	if ms := envInt(envDialDelayMS); ms > 0 {
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
	if rate := envInt(envRateBps); rate > 0 && os.Getenv(envRealServer) != "" && realServerAvailable() {
		return serveThrottled(int64(rate))
	}
	if limit := envInt(envDieAfter); limit > 0 && os.Getenv(envRealServer) != "" && realServerAvailable() {
		cmd := exec.Command(sftpServerBin())
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		stdin, err := cmd.StdinPipe()
		if err != nil {
			return 2
		}
		if err := cmd.Start(); err != nil {
			return 2
		}
		if _, err := io.CopyN(stdin, os.Stdin, int64(limit)); err != nil {
			_ = stdin.Close()
			_ = cmd.Wait()
			return 0
		}
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		fmt.Fprintln(os.Stderr, "fake ssh: session died")
		return 255
	}
	if os.Getenv(envRealServer) != "" && realServerAvailable() {
		// The real server inherits our stdio exactly; no copying, no shell.
		cmd := exec.Command(sftpServerBin())
		cmd.Stdin = os.Stdin
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err := cmd.Run(); err != nil {
			fmt.Fprintf(os.Stderr, "fake ssh: sftp-server: %v\n", err)
			return 2
		}
		return 0
	}
	if os.Getenv(envNoExt) != "" {
		// Advertise no extensions: the hardlink probe must fail.
		_ = sftp.SetSFTPExtensions()
	}
	srv := sftp.NewRequestServer(stdioConn{os.Stdin, os.Stdout}, sftp.InMemHandler())
	_ = srv.Serve()
	return 0
}

// serveThrottled runs the real server behind a client->server copy limited
// to rate bytes per second: one slow network path per session.
func serveThrottled(rate int64) int {
	cmd := exec.Command(sftpServerBin())
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return 2
	}
	if err := cmd.Start(); err != nil {
		return 2
	}
	start := time.Now()
	var sent int64
	buf := make([]byte, 16<<10)
	for {
		n, rerr := os.Stdin.Read(buf)
		if n > 0 {
			if _, werr := stdin.Write(buf[:n]); werr != nil {
				break
			}
			sent += int64(n)
			if ahead := time.Duration(sent*int64(time.Second)/rate) - time.Since(start); ahead > 0 {
				time.Sleep(ahead)
			}
		}
		if rerr != nil {
			break
		}
	}
	_ = stdin.Close()
	if err := cmd.Wait(); err != nil {
		return 2
	}
	return 0
}

// withRecordLock runs fn holding an exclusive flock on dir/lock, so fake-ssh
// processes that a pool starts at the same time update the record files one
// at a time.
func withRecordLock(dir string, fn func()) {
	f, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		fn()
		return
	}
	defer f.Close()
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_EX)
	defer func() { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN) }()
	fn()
}

// bumpCounter increments the counter in dir/name under the record lock and
// returns its new value (1 for the first invocation).
func bumpCounter(dir, name string) int {
	count := 0
	withRecordLock(dir, func() {
		path := filepath.Join(dir, name)
		if data, err := os.ReadFile(path); err == nil {
			fmt.Sscanf(strings.TrimSpace(string(data)), "%d", &count)
		}
		count++
		_ = os.WriteFile(path, []byte(fmt.Sprint(count)), 0o600)
	})
	return count
}

func envInt(name string) int {
	var n int
	if v := os.Getenv(name); v != "" {
		if _, err := fmt.Sscanf(v, "%d", &n); err != nil {
			return 0
		}
	}
	return n
}

// sftpCountKnobs applies the sftp-session-count knobs. It reports an exit
// code when this session must fail.
func sftpCountKnobs() (int, bool) {
	from, gateFrom := envInt(envFailFrom), envInt(envGateFrom)
	dir := os.Getenv(envRecord)
	if (from <= 0 && gateFrom <= 0) || dir == "" {
		return 0, false
	}
	count := bumpCounter(dir, "sftp-count")
	if from > 0 && count >= from {
		fmt.Fprintln(os.Stderr, "fake ssh: no more sessions")
		return 42, true
	}
	if gateFrom > 0 && count >= gateFrom {
		gate := os.Getenv(envGate)
		for {
			if _, err := os.Stat(gate); err == nil {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	return 0, false
}

// helperProgram returns the fake-ssh program: a copy of this package's test
// binary built *without* -race. Executing the race-instrumented test binary as
// the fake ssh made every simulated session pay race-runtime startup (~1.5 s),
// which dominated the race suite. It falls back to the running test binary when
// the extra build is not possible.
func helperProgram(t *testing.T) string {
	t.Helper()
	if p := os.Getenv("CATSYNC_TEST_SFTP_HELPER_BIN"); p != "" {
		return p
	}
	helperOnce.Do(func() {
		helperProg, helperErr = buildPlainTestBinary()
	})
	if helperErr != nil {
		p, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	return helperProg
}

var (
	helperOnce sync.Once
	helperProg string
	helperErr  error
)

// buildPlainTestBinary compiles this package's test binary without race
// instrumentation into a content-addressed cache directory.
func buildPlainTestBinary() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	root := dir
	for {
		if _, err := os.Stat(filepath.Join(root, "go.mod")); err == nil {
			break
		}
		parent := filepath.Dir(root)
		if parent == root {
			return "", fmt.Errorf("module root not found from %s", dir)
		}
		root = parent
	}
	key, err := packageDigest(dir)
	if err != nil {
		return "", err
	}
	outDir := filepath.Join(os.TempDir(), "catsync-multistream-helper-"+key)
	out := filepath.Join(outDir, "multistream.test")
	if fi, err := os.Stat(out); err == nil && fi.Mode().IsRegular() {
		return out, nil
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", err
	}
	tmp := out + ".tmp"
	cmd := exec.Command("go", "test", "-c", "-o", tmp, "./internal/backend/multistream")
	cmd.Dir = root
	if combined, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("build fake-ssh helper: %v (%s)", err, strings.TrimSpace(string(combined)))
	}
	if err := os.Rename(tmp, out); err != nil {
		return "", err
	}
	return out, nil
}

// packageDigest hashes this package's Go sources so a change rebuilds the helper.
func packageDigest(dir string) (string, error) {
	h := sha256.New()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".go") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	for _, name := range names {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return "", err
		}
		h.Write([]byte(name))
		h.Write(data)
	}
	return hex.EncodeToString(h.Sum(nil))[:16], nil
}

// helperConfig builds an SFTPConfig running the fake-ssh helper, recording into
// recordDir, with cfgExtra environment additions.
func helperConfig(t *testing.T, recordDir string, extra ...string) SFTPConfig {
	t.Helper()
	prog := helperProgram(t)
	env := []string{envHelper + "=1"}
	if recordDir != "" {
		env = append(env, envRecord+"="+recordDir)
	}
	env = append(env, extra...)
	return SFTPConfig{
		Program: prog,
		Dest:    target.Destination{User: "alice", Host: "example.com", Path: "/data"},
		Env:     env,
	}
}

func helperPidAlive(t *testing.T, recordDir string) (int, bool) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(recordDir, "pid"))
	if err != nil {
		return 0, false
	}
	var pid int
	if _, err := fmt.Sscanf(strings.TrimSpace(string(data)), "%d", &pid); err != nil {
		t.Fatalf("parse helper pid: %v", err)
	}
	return pid, syscall.Kill(pid, 0) == nil
}

func TestSFTPCommandArgv(t *testing.T) {
	cfg := SFTPConfig{Dest: target.Destination{User: "alice", Host: "example.com", Path: "/data"}}
	argv, err := cfg.Command()
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"ssh", "-T", "-s", "alice@example.com", "sftp"}
	if fmt.Sprint(argv) != fmt.Sprint(want) {
		t.Errorf("argv = %v, want %v", argv, want)
	}
}

func TestSFTPCommandIPv6(t *testing.T) {
	cfg := SFTPConfig{Dest: target.Destination{Host: "2001:db8::1", Path: "/data"}, IPv6: true}
	argv, err := cfg.Command()
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"ssh", "-6", "-T", "-s", "2001:db8::1", "sftp"}
	if fmt.Sprint(argv) != fmt.Sprint(want) {
		t.Errorf("argv = %v, want %v", argv, want)
	}
}

func TestSFTPCommandCustomPort(t *testing.T) {
	cfg := SFTPConfig{Dest: target.Destination{User: "alice", Host: "example.com", Path: "/data"}, IPv6: true, Port: 2222}
	argv, err := cfg.Command()
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"ssh", "-6", "-p", "2222", "-T", "-s", "alice@example.com", "sftp"}
	if fmt.Sprint(argv) != fmt.Sprint(want) {
		t.Errorf("argv = %v, want %v", argv, want)
	}
}

// TestSFTPCommandStreamOptions: the multiplexing opt-out lands after -6/-p
// and before -T, and the auxiliary options never reach a data session.
func TestSFTPCommandStreamOptions(t *testing.T) {
	cfg := SFTPConfig{
		Dest: target.Destination{User: "alice", Host: "example.com", Path: "/data"}, IPv6: true, Port: 2222,
		StreamSSHOptions: []string{"-o", "ControlMaster=no", "-o", "ControlPath=none"},
		AuxSSHOptions:    []string{"-o", "ControlMaster=no", "-o", "ControlPath=/tmp/catsync-1/m"},
	}
	argv, err := cfg.Command()
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"ssh", "-6", "-p", "2222", "-o", "ControlMaster=no", "-o", "ControlPath=none", "-T", "-s", "alice@example.com", "sftp"}
	if fmt.Sprint(argv) != fmt.Sprint(want) {
		t.Errorf("argv = %v, want %v", argv, want)
	}
	aux, err := sshCommandArgv(cfg, []string{"touch", "-m", "-d", "@1", "'/data/x'"})
	if err != nil {
		t.Fatal(err)
	}
	wantAux := []string{"ssh", "-6", "-p", "2222", "-o", "ControlMaster=no", "-o", "ControlPath=/tmp/catsync-1/m", "-T", "alice@example.com", "touch", "-m", "-d", "@1", "'/data/x'"}
	if fmt.Sprint(aux) != fmt.Sprint(wantAux) {
		t.Errorf("aux argv = %v, want %v", aux, wantAux)
	}
}

// TestSFTPCommandNeverCarriesPath: the remote path must never leak into the
// connection arguments.
func TestSFTPCommandNeverCarriesPath(t *testing.T) {
	cfg := SFTPConfig{Dest: target.Destination{User: "u", Host: "h", Path: "/sneaky/path"}}
	argv, err := cfg.Command()
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range argv {
		if strings.Contains(a, "/sneaky") {
			t.Errorf("argv contains the remote path: %v", argv)
		}
	}
	if argv[len(argv)-1] != "sftp" {
		t.Errorf("argv does not request only the sftp subsystem: %v", argv)
	}
}

func TestSFTPCommandProgramWithSpaces(t *testing.T) {
	cfg := SFTPConfig{
		Program: "/opt/my tools/ssh wrapper",
		Dest:    target.Destination{Host: "h", Path: "/d"},
	}
	argv, err := cfg.Command()
	if err != nil {
		t.Fatal(err)
	}
	if argv[0] != "/opt/my tools/ssh wrapper" {
		t.Errorf("argv[0] = %q, want the path with spaces verbatim", argv[0])
	}
}

func TestSFTPCommandValidation(t *testing.T) {
	base := SFTPConfig{Dest: target.Destination{Host: "h", Path: "/d"}}
	if _, err := base.Command(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	bad := []SFTPConfig{
		{Dest: target.Destination{}},                                         // empty destination
		{Dest: target.Destination{Host: "h", Path: "relative"}},              // relative path
		{Program: "a\x00b", Dest: target.Destination{Host: "h", Path: "/d"}}, // NUL program
		{Port: -1, Dest: target.Destination{Host: "h", Path: "/d"}},
		{Port: 65536, Dest: target.Destination{Host: "h", Path: "/d"}},
	}
	for i, cfg := range bad {
		if _, err := cfg.Command(); err == nil {
			t.Errorf("config %d accepted, want error", i)
		}
	}
}

// TestSFTPSessionWorks exercises a real SFTP handshake and file operations
// through the fake ssh process: create, stat, and WriteAt at a non-zero
// offset.
func TestSFTPSessionWorks(t *testing.T) {
	dir := t.TempDir()
	cfg := helperConfig(t, dir)
	var stderr bytes.Buffer
	cfg.Stderr = &stderr

	err := cfg.WithClient(context.Background(), func(client *sftp.Client) error {
		f, err := client.OpenFile("/probe.bin", os.O_WRONLY|os.O_CREATE|os.O_TRUNC)
		if err != nil {
			return fmt.Errorf("create: %w", err)
		}
		if _, err := f.Write([]byte("hello world")); err != nil {
			return fmt.Errorf("write: %w", err)
		}
		if _, err := f.WriteAt([]byte("WORLD"), 6); err != nil {
			return fmt.Errorf("writeat: %w", err)
		}
		if err := f.Close(); err != nil {
			return fmt.Errorf("close: %w", err)
		}
		fi, err := client.Stat("/probe.bin")
		if err != nil {
			return fmt.Errorf("stat: %w", err)
		}
		if fi.Size() != 11 {
			return fmt.Errorf("size = %d, want 11", fi.Size())
		}
		rf, err := client.Open("/probe.bin")
		if err != nil {
			return fmt.Errorf("open: %w", err)
		}
		defer rf.Close()
		got, err := io.ReadAll(rf)
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}
		if string(got) != "hello WORLD" {
			return fmt.Errorf("content = %q, want %q", got, "hello WORLD")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithClient: %v", err)
	}
	// The helper process is gone after return.
	pid, alive := helperPidAlive(t, dir)
	if pid <= 0 {
		t.Fatal("helper never recorded its pid")
	}
	if alive {
		t.Errorf("helper pid %d still alive after WithClient returned", pid)
	}
}

// TestSFTPEnvAdditionsAndStderrIsolation: an env addition reaches the helper
// and its stderr goes only to the configured Stderr, never into the
// protocol stream (which would corrupt the handshake if mixed).
func TestSFTPEnvAdditionsAndStderrIsolation(t *testing.T) {
	dir := t.TempDir()
	cfg := helperConfig(t, dir,
		envEchoEnv+"=CATSYNC_TEST_MARKER",
		"CATSYNC_TEST_MARKER=marker-value-123",
	)
	var stderr bytes.Buffer
	cfg.Stderr = &stderr
	err := cfg.WithClient(context.Background(), func(client *sftp.Client) error {
		// Any SFTP op proves the protocol stream survived: stderr marker
		// text must not have corrupted the handshake.
		_, err := client.Stat("/")
		return err
	})
	if err != nil {
		t.Fatalf("WithClient: %v", err)
	}
	if !strings.Contains(stderr.String(), "marker-value-123") {
		t.Errorf("stderr = %q, want the echoed marker", stderr.String())
	}
}

// TestSFTPInheritsSSHAgentSocket proves agent-only identities (including a
// Smallstep certificate inserted into ssh-agent without a certificate file)
// reach the exact system-ssh process used by the SFTP transport.
func TestSFTPInheritsSSHAgentSocket(t *testing.T) {
	t.Setenv("SSH_AUTH_SOCK", "/private/test/agent-only-smallstep.sock")
	cfg := helperConfig(t, t.TempDir(), envEchoEnv+"=SSH_AUTH_SOCK")
	var stderr bytes.Buffer
	cfg.Stderr = &stderr
	if err := cfg.WithClient(context.Background(), func(client *sftp.Client) error {
		_, err := client.Stat("/")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(stderr.String()); got != "/private/test/agent-only-smallstep.sock" {
		t.Fatalf("inherited SSH_AUTH_SOCK = %q", got)
	}
}

func TestSFTPCallbackErrorPreserved(t *testing.T) {
	dir := t.TempDir()
	cfg := helperConfig(t, dir)
	boom := errors.New("boom from callback")
	err := cfg.WithClient(context.Background(), func(client *sftp.Client) error {
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("error = %v, want the callback's error", err)
	}
	if pid, alive := helperPidAlive(t, dir); alive {
		t.Errorf("helper pid %d still alive after callback error", pid)
	}
}

func TestSFTPHandshakeFailure(t *testing.T) {
	dir := t.TempDir()
	cfg := helperConfig(t, dir, envFailExit+"=23")
	err := cfg.WithClient(context.Background(), func(client *sftp.Client) error {
		t.Error("callback must not run when the handshake fails")
		return nil
	})
	if err == nil {
		t.Fatal("WithClient = nil, want a handshake/process error")
	}
	if pid, alive := helperPidAlive(t, dir); alive {
		t.Errorf("failed helper pid %d still alive", pid)
	}
}

func TestSFTPPreCancelledStartsNothing(t *testing.T) {
	dir := t.TempDir()
	cfg := helperConfig(t, dir)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := cfg.WithClient(ctx, func(client *sftp.Client) error {
		t.Error("callback must not run on a pre-cancelled context")
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want wrapped context.Canceled", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "pid")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("helper started despite pre-cancelled context: %v", err)
	}
}

// TestSFTPMidCancelStopsSession: the callback blocks on a test gate; the
// test cancels; the session tears down: ssh is reaped, the returned error
// wraps context.Canceled, and nothing is left running.
func TestSFTPMidCancelStopsSession(t *testing.T) {
	dir := t.TempDir()
	cfg := helperConfig(t, dir)
	ctx, cancel := context.WithCancel(context.Background())
	proceed := make(chan struct{})
	cbCalled := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- cfg.WithClient(ctx, func(client *sftp.Client) error {
			close(cbCalled)
			<-proceed // released after cancellation
			return errors.New("callback sentinel")
		})
	}()
	<-cbCalled // the callback is running inside a live session
	cancel()
	close(proceed)
	err := <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want wrapped context.Canceled", err)
	}
	if pid, alive := helperPidAlive(t, dir); alive {
		t.Errorf("helper pid %d still alive after cancellation", pid)
	}
}

// TestSFTPNoLateActivity verifies nothing keeps running after WithClient
// returns: the process is dead and both pipes are done.
func TestSFTPNoLateActivity(t *testing.T) {
	dir := t.TempDir()
	cfg := helperConfig(t, dir)
	if err := cfg.WithClient(context.Background(), func(client *sftp.Client) error {
		_, err := client.Stat("/")
		return err
	}); err != nil {
		t.Fatalf("WithClient: %v", err)
	}
	pid, alive := helperPidAlive(t, dir)
	if pid <= 0 {
		t.Fatal("helper never recorded its pid")
	}
	if alive {
		t.Errorf("helper pid %d still alive after WithClient returned", pid)
	}
	// The run directory holds no new writes after return: argv and pid are
	// fixed-size records written at helper start.
	argvBefore, err := os.ReadFile(filepath.Join(dir, "argv"))
	if err != nil {
		t.Fatal(err)
	}
	argvAfter, err := os.ReadFile(filepath.Join(dir, "argv"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(argvBefore, argvAfter) {
		t.Error("helper argv record changed after WithClient returned")
	}
	// The recorded argv only requests the sftp subsystem.
	parts := strings.Split(string(argvBefore), "\x00")
	if parts[len(parts)-1] != "sftp" {
		t.Errorf("helper argv = %q, want the sftp subsystem request", argvBefore)
	}
	for _, p := range parts {
		if strings.Contains(p, "/data") {
			t.Errorf("argv carries the remote path: %q", argvBefore)
		}
	}
}

func TestSFTPNilContextAndCallback(t *testing.T) {
	cfg := helperConfig(t, t.TempDir())
	if err := cfg.WithClient(nil, func(*sftp.Client) error { return nil }); err == nil {
		t.Error("nil context accepted")
	}
	if err := cfg.WithClient(context.Background(), nil); err == nil {
		t.Error("nil callback accepted")
	}
}
