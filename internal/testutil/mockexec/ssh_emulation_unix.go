//go:build unix

package mockexec

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pkg/sftp"

	"github.com/dotfrankruan/CatSync/internal/epochtime"
)

// sftpServerBin is the real OpenSSH sftp-server used to emulate the remote
// end of an ssh SFTP subsystem invocation.
// sftpServerCandidates lists where OpenSSH installs sftp-server: macOS uses
// /usr/libexec, Debian/Ubuntu use /usr/lib/openssh.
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

// SFTPServerAvailable reports whether the real sftp-server binary exists.
func SFTPServerAvailable() bool {
	return sftpServerBin() != ""
}

// envSFTPFailNth makes the Nth SFTP subsystem invocation in this record
// directory exit 42 without serving: a deterministic session failure for
// resume tests. Sequential starts make the counter file race-free.
const envSFTPFailNth = "MOCKEXEC_SFTP_FAILNTH"

// EnvSFTPFailFrom makes every SFTP subsystem invocation from the Nth on exit
// 42 without serving: a server that accepts no more sessions.
const EnvSFTPFailFrom = "MOCKEXEC_SFTP_FAILFROM"

// EnvSFTPDieAfter makes every served SFTP session die abruptly (the server is
// killed and the mock exits 255) once it has forwarded that many bytes from
// the client: a deterministic "ssh died mid-session".
const EnvSFTPDieAfter = "MOCKEXEC_SFTP_DIE_AFTER"

// EnvSFTPNoExt makes the emulated SFTP server advertise no extensions at
// all: the hardlink capability probe then reports unsupported.
const EnvSFTPNoExt = "MOCKEXEC_SFTP_NOEXT"

// EnvSFTPRejectBatch makes every SFTP login that carries -o BatchMode=yes
// fail like a password-only account under BatchMode (exit 255, "Permission
// denied"), while interactive logins work: the eager-ramp path.
const EnvSFTPRejectBatch = "MOCKEXEC_SFTP_REJECT_BATCH"

// EnvSFTPHoldData makes every served SFTP session hold its READ and WRITE
// requests until N FSTAT requests (one per handle a transfer opens) have
// been seen across all sessions of the record directory, then a short
// settle time: a file cannot finish before N handles exist, which makes
// session-usage assertions deterministic. Each session also appends
// "<reads> <writes>" to SFTPDataLog when it ends.
const EnvSFTPHoldData = "MOCKEXEC_SFTP_HOLD_DATA"

// SFTPDataLog is the record-directory file that EnvSFTPHoldData sessions
// append their READ/WRITE request counts to, one line per session.
const SFTPDataLog = "sftp-data"

// sftpFstatLog counts FSTAT requests across sessions, one byte each
// (O_APPEND single-byte writes never interleave).
const sftpFstatLog = "sftp-fstats"

// EnvSFTPTrackLog appends "start <pid>"/"end <pid>" lines around every
// served SFTP session to the named file, in the format of the script-mode
// track_log key, so tests can measure concurrent rsync plus SFTP processes.
const EnvSFTPTrackLog = "MOCKEXEC_SFTP_TRACK_LOG"

// EnvSFTPDialDelayMS makes every served SFTP session wait this many
// milliseconds before answering the handshake, like a login round trip, so
// a pool's concurrent background dials overlap in time.
const EnvSFTPDialDelayMS = "MOCKEXEC_SFTP_DIAL_DELAY_MS"

// EnvSFTPHoldFrom makes every SFTP subsystem invocation from the Nth on
// (counted per EnvRecordDir under a file lock, so concurrent dials count
// exactly) stay in its login until it is signalled. The pool then cannot
// finish ramping on any machine speed, so a test can interrupt mid-ramp
// deterministically.
const EnvSFTPHoldFrom = "MOCKEXEC_SFTP_HOLD_FROM"

// EnvSSHLoginLog appends "start <pid>"/"end <pid>" lines (the track_log
// format) around every emulated login: an SFTP session from its start until
// it answers the handshake (after EnvSFTPDialDelayMS), and a controlled
// helper command (touch, test, mkdir, and the source scripts) for its whole
// run, after EnvSSHHelperDelayMS, unless it runs as a session on an
// emulated multiplexing master, which is no login. Tests merge it with
// rsync's track_log to measure the logins a run has in progress at once.
// Every logged "start" gets its "end", also for a login aborted by SIGTERM
// or SIGINT (see loginSpan).
const EnvSSHLoginLog = "MOCKEXEC_SSH_LOGIN_LOG"

// EnvSSHHelperDelayMS makes every emulated helper command wait this many
// milliseconds first, like the login round trip of a real ssh command.
const EnvSSHHelperDelayMS = "MOCKEXEC_SSH_HELPER_DELAY_MS"

// EnvSSHNative gates the ssh emulation: only with it set does the mock ssh
// answer SFTP subsystem and controlled metadata commands against the local
// filesystem. Without it the tool stays purely script-driven, so legacy
// script-mode tests keep full control.
const EnvSSHNative = "MOCKEXEC_SSH_NATIVE"

// EnvSSHHashTool selects the SHA-256 utility reported by the capability
// probe in tests. Empty means no supported tool.
const EnvSSHHashTool = "MOCKEXEC_SSH_HASH_TOOL"

// sshEmulation handles an invocation of the mock "ssh" tool that asks for
// the SFTP subsystem or runs one of the controlled metadata commands the
// native large-file backend uses (touch -m -d @epoch.nanos, test -ef,
// mkdir -p). Everything else returns handled=false so the script behavior
// applies. The remote filesystem is the local filesystem.
func sshEmulation(args []string) (int, bool) {
	// Connection-multiplexing control (master start, -O exit) is answered
	// in every mode: it never reaches a remote command.
	if code, handled := sshMuxEmulation(args); handled {
		return code, true
	}
	// Default script-mode tests emulate a minimal remote with no hash
	// utility. This exact capability probe is safe to answer without the
	// broader native-filesystem emulation and exercises auto's size-only
	// downgrade path.
	if len(args) > 0 && strings.Contains(args[len(args)-1], "command -v sha256sum") && strings.Contains(args[len(args)-1], "command -v openssl") {
		tool := os.Getenv(EnvSSHHashTool)
		if tool == "" {
			tool = "none"
		}
		fmt.Fprint(os.Stdout, tool)
		return 0, true
	}
	if os.Getenv(EnvSSHNative) == "" {
		return 0, false
	}
	// Skip the leading options CatSync emits, including the operands of -p
	// and -o (connection-multiplexing options), then
	// the [user@]host token;
	// the rest is the remote command, each element shell-quoted by the
	// caller.
	i := 0
	for i < len(args) {
		switch args[i] {
		case "-6", "-T", "-s":
			i++
		case "-p", "-o":
			// -o carries the connection-multiplexing options and the
			// BatchMode=yes that background SFTP dials use.
			if i+1 >= len(args) {
				return 0, false
			}
			i += 2
		default:
			goto optionsDone
		}
	}

optionsDone:
	if i >= len(args) {
		return 0, false
	}
	i++ // host
	if i > len(args) {
		return 0, false
	}
	cmd := args[i:]
	for j := range cmd {
		cmd[j] = unquoteShellWord(cmd[j])
	}
	if len(cmd) == 0 {
		return 0, false
	}
	if !(len(cmd) == 1 && cmd[0] == "sftp") {
		// A helper served as a session on the emulated master makes no
		// login (a refused session that fell back to a direct connection
		// does).
		if login := os.Getenv(EnvSSHLoginLog); login != "" && !servedByMaster {
			span := beginLogin(login)
			span.dieOnSignal()
			defer span.end()
		}
		if ms := envPositive(EnvSSHHelperDelayMS); ms > 0 {
			time.Sleep(time.Duration(ms) * time.Millisecond)
		}
	}
	switch {
	case len(cmd) == 1 && cmd[0] == "sftp":
		if os.Getenv(EnvSFTPRejectBatch) != "" && hasBatchMode(args[:i]) {
			fmt.Fprintln(os.Stderr, "u@h: Permission denied (publickey,password).")
			return 255, true
		}
		if failNthSFTPSession() {
			return 42, true
		}
		if log := os.Getenv(EnvSFTPTrackLog); log != "" {
			appendLine(log, "start")
			defer appendLine(log, "end")
		}
		// The login: from here until the SFTP handshake can be answered.
		// A dial aborted meanwhile (SIGTERM) still records the end of its
		// login, however late in the login the signal lands.
		span := beginLogin(os.Getenv(EnvSSHLoginLog))
		if holdThisSFTPSession() {
			// Never answer the handshake; leave only when the dial is
			// aborted.
			<-span.sigs
			span.end()
			return 143, true
		}
		if ms := envPositive(EnvSFTPDialDelayMS); ms > 0 {
			// The login cost: the process is alive (and tracked) but has
			// not answered the SFTP handshake yet.
			select {
			case <-time.After(time.Duration(ms) * time.Millisecond):
			case <-span.sigs:
				span.end()
				return 143, true
			}
		}
		span.end()
		if span.pending() {
			// Aborted just as the login finished.
			return 143, true
		}
		if os.Getenv(EnvSFTPNoExt) != "" {
			return serveInMemNoExt(), true
		}
		return serveSFTP(), true
	case cmd[0] == "touch":
		return emulateTouch(cmd), true
	case cmd[0] == "test":
		return emulateTest(cmd), true
	case cmd[0] == "mkdir":
		return emulateMkdir(cmd), true
	case len(cmd) == 1 && strings.HasPrefix(cmd[0], "mkdir -p"):
		// The production code sends mkdir as one joined, shell-quoted
		// string ("mkdir -p 'a' 'b'"): extract the quoted directory list.
		dirs := extractQuotedTokens(cmd[0][len("mkdir -p"):])
		if len(dirs) == 0 {
			return 0, false
		}
		for _, d := range dirs {
			if err := os.MkdirAll(d, 0o755); err != nil {
				fmt.Fprintf(os.Stderr, "mockexec: mkdir: %v\n", err)
				return 1, true
			}
		}
		return 0, true
	case len(cmd) == 1 && strings.Contains(cmd[0], "-mindepth 1") && strings.HasPrefix(cmd[0], "if [ -d "):
		// Source discovery (a destination manifest lacks -mindepth and
		// keeps the scripted behavior).
		return emulateSourceManifest(cmd[0]), true
	case len(cmd) == 1 && strings.HasPrefix(cmd[0], "if [ -f "):
		return emulateSourceIdentity(cmd[0]), true
	case len(cmd) == 1 && strings.HasPrefix(cmd[0], "set -e; out=$("):
		c := exec.Command("/bin/sh", "-c", cmd[0])
		c.Stdout, c.Stderr = os.Stdout, os.Stderr
		if err := c.Run(); err != nil {
			if exitErr, ok := err.(*exec.ExitError); ok {
				return exitErr.ExitCode(), true
			}
			return 2, true
		}
		return 0, true
	}
	return 0, false
}

// emulateSourceManifest implements the remote source discovery script over
// the local filesystem: a directory produces the "D" mode record and every
// non-directory entry relative to it, a regular file produces the "F" mode
// record and that one file's base name. Anything else exits with the
// no-such-directory status the production script uses.
func emulateSourceManifest(script string) int {
	const prefix = "if [ -d "
	end := strings.Index(script, " ]; then")
	if end < 0 {
		fmt.Fprintln(os.Stderr, "mockexec: malformed source manifest probe")
		return 2
	}
	p := unquoteShellWord(script[len(prefix):end])
	fi, err := os.Lstat(p)
	if err != nil {
		return 42
	}
	if fi.Mode().IsRegular() {
		fmt.Fprintf(os.Stdout, "F%c", 0)
		fmt.Fprintf(os.Stdout, "%s%c%c%c%d%c%s%c", filepath.Base(p), 0, typeLetter(fi), 0, fi.Size(), 0, epochtime.Format(fi.ModTime()), 0)
		return 0
	}
	if !fi.IsDir() {
		fmt.Fprintln(os.Stderr, "catsync: source exists but is not a regular file or directory")
		return 42
	}
	fmt.Fprintf(os.Stdout, "D%c", 0)
	return walkSourceManifest(p, "")
}

// walkSourceManifest emits the records for dir, relative to root, in sorted
// order (find's order is not reproducible; the parser is order-agnostic).
func walkSourceManifest(dir, rel string) int {
	entries, err := os.ReadDir(dir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "mockexec: read %s: %v\n", dir, err)
		return 1
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	for _, entry := range entries {
		childRel := entry.Name()
		if rel != "" {
			childRel = rel + "/" + childRel
		}
		info, err := entry.Info()
		if err != nil {
			fmt.Fprintf(os.Stderr, "mockexec: stat %s: %v\n", childRel, err)
			return 1
		}
		if info.IsDir() && info.Mode()&os.ModeSymlink == 0 {
			if code := walkSourceManifest(filepath.Join(dir, entry.Name()), childRel); code != 0 {
				return code
			}
			continue
		}
		fmt.Fprintf(os.Stdout, "%s%c%c%c%d%c%s%c", childRel, 0, typeLetter(info), 0, info.Size(), 0, epochtime.Format(info.ModTime()), 0)
	}
	return 0
}

// typeLetter renders GNU find's %y letter for a file mode.
func typeLetter(fi os.FileInfo) byte {
	switch {
	case fi.Mode()&os.ModeSymlink != 0:
		return 'l'
	case fi.Mode().IsRegular():
		return 'f'
	case fi.Mode()&os.ModeNamedPipe != 0:
		return 'p'
	case fi.Mode()&os.ModeSocket != 0:
		return 's'
	case fi.Mode()&os.ModeDevice != 0 && fi.Mode()&os.ModeCharDevice != 0:
		return 'c'
	case fi.Mode()&os.ModeDevice != 0:
		return 'b'
	}
	return '?'
}

func emulateSourceIdentity(script string) int {
	const prefix = "if [ -f "
	const suffix = " ] && [ ! -L "
	end := strings.Index(script, suffix)
	if end < 0 {
		fmt.Fprintln(os.Stderr, "mockexec: malformed source identity probe")
		return 2
	}
	p := unquoteShellWord(script[len(prefix):end])
	fi, err := os.Lstat(p)
	if err != nil || !fi.Mode().IsRegular() || fi.Mode()&os.ModeSymlink != 0 {
		return 44
	}
	fmt.Fprintf(os.Stdout, "file%c%d%c%s%c", 0, fi.Size(), 0, epochtime.Format(fi.ModTime()), 0)
	return 0
}

// extractQuotedTokens returns the single-quoted words of s, unquoted. The
// production shell quote renders every path as one single-quoted word.
func extractQuotedTokens(s string) []string {
	var out []string
	for {
		i := strings.IndexByte(s, '\'')
		if i < 0 {
			return out
		}
		s = s[i+1:]
		var b strings.Builder
		for {
			j := strings.IndexByte(s, '\'')
			if j < 0 {
				return out
			}
			b.WriteString(s[:j])
			s = s[j+1:]
			if strings.HasPrefix(s, "\\'") {
				// The '\'' escape: literal quote continues the word.
				b.WriteByte('\'')
				s = s[3:]
				continue
			}
			break
		}
		out = append(out, b.String())
	}
}

// failNthSFTPSession reports whether this SFTP invocation should fail: the
// envSFTPFailNth-th subsystem call in this record directory, or any call
// from the EnvSFTPFailFrom-th on.
func failNthSFTPSession() bool {
	nth, from := os.Getenv(envSFTPFailNth), os.Getenv(EnvSFTPFailFrom)
	if nth == "" && from == "" {
		return false
	}
	var n, f, count int
	if nth != "" {
		if _, err := fmt.Sscanf(nth, "%d", &n); err != nil {
			n = 0
		}
	}
	if from != "" {
		if _, err := fmt.Sscanf(from, "%d", &f); err != nil {
			f = 0
		}
	}
	if n <= 0 && f <= 0 {
		return false
	}
	dir := os.Getenv(EnvRecordDir)
	if dir == "" {
		return false
	}
	p := filepath.Join(dir, "sftp-count")
	if data, err := os.ReadFile(p); err == nil {
		fmt.Sscanf(strings.TrimSpace(string(data)), "%d", &count)
	}
	count++
	_ = os.WriteFile(p, []byte(strconv.Itoa(count)), 0o600)
	return count == n || (f > 0 && count >= f)
}

// serveSFTP runs the real OpenSSH sftp-server with our own stdin/stdout, so
// the wire protocol, exclusive create, truncate, chmod, fsync, hardlink,
// and stat all behave exactly as a real remote end would.
func serveSFTP() int {
	if !SFTPServerAvailable() {
		fmt.Fprintf(os.Stderr, "mockexec: sftp-server not available\n")
		return 2
	}
	c := exec.Command(sftpServerBin())
	c.Stdin = os.Stdin
	c.Stdout = os.Stdout
	c.Stderr = os.Stderr
	var limit int64
	if v := os.Getenv(EnvSFTPDieAfter); v != "" {
		if _, err := fmt.Sscanf(v, "%d", &limit); err != nil {
			limit = 0
		}
	}
	if hold := envPositive(EnvSFTPHoldData); hold > 0 && limit <= 0 {
		return serveSFTPHeld(c, hold)
	}
	if limit <= 0 {
		if err := c.Run(); err != nil {
			fmt.Fprintf(os.Stderr, "mockexec: sftp-server: %v\n", err)
			return 2
		}
		return 0
	}
	c.Stdin = nil
	stdin, err := c.StdinPipe()
	if err != nil {
		return 2
	}
	if err := c.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "mockexec: sftp-server: %v\n", err)
		return 2
	}
	if _, err := io.CopyN(stdin, os.Stdin, limit); err != nil {
		// The client ended the session before the limit: orderly exit.
		_ = stdin.Close()
		_ = c.Wait()
		return 0
	}
	// Abrupt death: the server never sees an orderly EOF.
	_ = c.Process.Kill()
	_ = c.Wait()
	fmt.Fprintln(os.Stderr, "mockexec: sftp session died")
	return 255
}

// hasBatchMode reports whether ssh options carry -o BatchMode=yes.
func hasBatchMode(opts []string) bool {
	for j := 0; j+1 < len(opts); j++ {
		if opts[j] == "-o" && opts[j+1] == "BatchMode=yes" {
			return true
		}
	}
	return false
}

func envPositive(name string) int {
	var n int
	if v := os.Getenv(name); v != "" {
		if _, err := fmt.Sscanf(v, "%d", &n); err != nil || n < 0 {
			return 0
		}
	}
	return n
}

// SFTP request types the held proxy looks at.
const (
	sshFxpRead  = 5
	sshFxpWrite = 6
	sshFxpFstat = 8
)

// serveSFTPHeld runs the real server behind a packet-level proxy of the
// client's requests (see EnvSFTPHoldData).
func serveSFTPHeld(c *exec.Cmd, hold int) int {
	dir := os.Getenv(EnvRecordDir)
	c.Stdin = nil
	stdin, err := c.StdinPipe()
	if err != nil {
		return 2
	}
	if err := c.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "mockexec: sftp-server: %v\n", err)
		return 2
	}
	var reads, writes int
	released := false
	var hdr [4]byte
	for {
		if _, err := io.ReadFull(os.Stdin, hdr[:]); err != nil {
			break
		}
		n := int(hdr[0])<<24 | int(hdr[1])<<16 | int(hdr[2])<<8 | int(hdr[3])
		body := make([]byte, n)
		if _, err := io.ReadFull(os.Stdin, body); err != nil {
			break
		}
		if n > 0 {
			switch body[0] {
			case sshFxpFstat:
				if dir != "" {
					if f, err := os.OpenFile(filepath.Join(dir, sftpFstatLog), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600); err == nil {
						_, _ = f.Write([]byte{1})
						_ = f.Close()
					}
				}
			case sshFxpRead, sshFxpWrite:
				if body[0] == sshFxpRead {
					reads++
				} else {
					writes++
				}
				if !released {
					waitForFstats(dir, hold)
					released = true
				}
			}
		}
		if _, err := stdin.Write(hdr[:]); err != nil {
			break
		}
		if _, err := stdin.Write(body); err != nil {
			break
		}
	}
	_ = stdin.Close()
	werr := c.Wait()
	if dir != "" {
		if f, err := os.OpenFile(filepath.Join(dir, SFTPDataLog), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600); err == nil {
			fmt.Fprintf(f, "%d %d\n", reads, writes)
			_ = f.Close()
		}
	}
	if werr != nil {
		return 2
	}
	return 0
}

// waitForFstats blocks until n FSTAT requests were seen (bounded, so a
// broken test fails instead of hanging), then lets the last handle settle.
func waitForFstats(dir string, n int) {
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		if fi, err := os.Stat(filepath.Join(dir, sftpFstatLog)); err == nil && fi.Size() >= int64(n) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
}

// serveInMemNoExt serves an in-memory SFTP server that advertises no
// extensions, for the hardlink-capability fallback tests.
func serveInMemNoExt() int {
	_ = sftp.SetSFTPExtensions()
	srv := sftp.NewRequestServer(stdioConn{os.Stdin, os.Stdout}, sftp.InMemHandler())
	_ = srv.Serve()
	return 0
}

// stdioConn joins stdin (read) and stdout (write) for the in-process SFTP
// server.
type stdioConn struct {
	io.Reader
	io.Writer
}

func (stdioConn) Close() error { return nil }

// unquoteShellWord reverses the single-quote shell quoting used by the
// production code (discovery.ShellQuote).
func unquoteShellWord(s string) string {
	if len(s) >= 2 && s[0] == '\'' && s[len(s)-1] == '\'' {
		return strings.ReplaceAll(s[1:len(s)-1], `'\''`, "'")
	}
	return s
}

// emulateTouch implements GNU `touch -m -d @<sec>.<nsec> <path>`: set the
// mtime with nanosecond precision, preserving atime.
func emulateTouch(cmd []string) int {
	if len(cmd) != 5 || cmd[1] != "-m" || cmd[2] != "-d" {
		fmt.Fprintln(os.Stderr, "mockexec: bad touch argv")
		return 2
	}
	if !strings.HasPrefix(cmd[3], "@") {
		fmt.Fprintln(os.Stderr, "mockexec: touch needs @epoch")
		return 2
	}
	mt, err := parseEpochNanos(cmd[3][1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "mockexec: %v\n", err)
		return 2
	}
	p := cmd[4]
	fi, err := os.Stat(p)
	if err != nil {
		fmt.Fprintf(os.Stderr, "mockexec: touch: %v\n", err)
		return 1
	}
	if err := os.Chtimes(p, fi.ModTime(), mt); err != nil {
		fmt.Fprintf(os.Stderr, "mockexec: touch: %v\n", err)
		return 1
	}
	return 0
}

// emulateTest implements `test <a> -ef <b>`.
func emulateTest(cmd []string) int {
	if len(cmd) != 4 || cmd[2] != "-ef" {
		fmt.Fprintln(os.Stderr, "mockexec: bad test argv")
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

// emulateMkdir implements `mkdir -p <dir>...`.
func emulateMkdir(cmd []string) int {
	if len(cmd) < 2 || cmd[1] != "-p" {
		fmt.Fprintln(os.Stderr, "mockexec: bad mkdir argv")
		return 2
	}
	for _, d := range cmd[2:] {
		if err := os.MkdirAll(d, 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "mockexec: mkdir: %v\n", err)
			return 1
		}
	}
	return 0
}

// parseEpochNanos parses GNU touch's "@SECONDS" operand as a true signed
// decimal: "@-0.5" is half a second before the epoch. It returns the instant
// so the caller can set exactly that mtime.
func parseEpochNanos(s string) (time.Time, error) {
	t, err := epochtime.Parse(s)
	if err != nil {
		return time.Time{}, err
	}
	return t, nil
}
