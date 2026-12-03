package discovery

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/dotfrankruan/CatSync/internal/epochtime"
	"github.com/dotfrankruan/CatSync/internal/target"
)

// Remote manifest format.
//
// The destination tree manifest is a stream of NUL-delimited records, one
// per remote regular file:
//
//	path  NUL  size  NUL  mtime  NUL
//
// path is slash-separated and relative to the destination root (find's %P),
// validated with ValidateRelPath so a manifest can never name a file
// outside the destination tree. size is the decimal byte count. mtime is
// decimal seconds since the Unix epoch with an optional fractional part,
// as printed by find's %T@. Precision beyond nanoseconds is accepted and
// truncated. NUL is the only
// delimiter, so paths may contain spaces, newlines, quotes, and any other
// byte except NUL.
//
// Parsing is streaming: at most one record is held in memory, each field is
// length-bounded, and malformed input is rejected with a record-numbered
// error wrapping ErrMalformedManifest.
const (
	// MaxManifestPathBytes bounds one path field in a manifest record.
	MaxManifestPathBytes = 1 << 16
	// maxManifestNumBytes bounds the size and mtime fields.
	maxManifestNumBytes = 64
)

// ErrMalformedManifest wraps every manifest parsing error; test it with
// errors.Is.
var ErrMalformedManifest = errors.New("discovery: malformed manifest")

// RemoteEntry is one remote regular file described by the manifest.
type RemoteEntry struct {
	// Path is the slash-separated path relative to the destination root.
	Path string
	// Size is the remote size in bytes.
	Size int64
	// ModTime is the remote modification time (UTC).
	ModTime time.Time
}

// SourceMode reports what the remote source operand itself is.
type SourceMode byte

const (
	// SourceModeDir is a source tree: records are relative to the root.
	SourceModeDir SourceMode = 'D'
	// SourceModeFile is a single remote file: the one record's path is the
	// file's base name and the transfer root is its parent directory.
	SourceModeFile SourceMode = 'F'
)

// ParseRemoteSourceManifest streams the remote source manifest: one mode
// record ("D" or "F"), then NUL-delimited records of path, GNU find %y type
// byte, size, and mtime. For a directory the records are relative to the
// root and directories are omitted by the producer; for a single file the
// one record's path is its base name. Regular files, symlinks, and other
// special entries map to the same Entry model used by local discovery, so
// planning is symmetric.
func ParseRemoteSourceManifest(r io.Reader, emit func(Entry) error) (SourceMode, error) {
	if emit == nil {
		return 0, errors.New("discovery: emit callback is nil")
	}
	br := bufio.NewReader(r)
	modeField, eof, err := readManifestField(br, 1)
	if eof {
		return 0, malformedf(0, "missing source mode record")
	}
	if err != nil {
		return 0, malformedf(0, "source mode: %v", err)
	}
	mode := SourceMode(modeField[0])
	if mode != SourceModeDir && mode != SourceModeFile {
		return 0, malformedf(0, "invalid source mode %q", modeField)
	}
	seen := make(map[string]struct{})
	for rec := 1; ; rec++ {
		path, eof, err := readManifestField(br, MaxManifestPathBytes)
		if err != nil {
			return 0, malformedf(rec, "path: %v", err)
		}
		if eof {
			return mode, nil
		}
		typeField, eof, err := readManifestField(br, 1)
		if err != nil || eof {
			return 0, malformedf(rec, "type: invalid or truncated field")
		}
		sizeField, eof, err := readManifestField(br, maxManifestNumBytes)
		if err != nil || eof {
			return 0, malformedf(rec, "size: invalid or truncated field")
		}
		mtimeField, eof, err := readManifestField(br, maxManifestNumBytes)
		if err != nil || eof {
			return 0, malformedf(rec, "mtime: invalid or truncated field")
		}
		if err := ValidateRelPath(path); err != nil {
			return 0, malformedf(rec, "path: %v", err)
		}
		if _, dup := seen[path]; dup {
			return 0, malformedf(rec, "duplicate record for path %q", path)
		}
		seen[path] = struct{}{}
		if mode == SourceModeFile && rec > 1 {
			return 0, malformedf(rec, "single-file source produced more than one record")
		}
		size, err := parseManifestSize(sizeField)
		if err != nil {
			return 0, malformedf(rec, "size: %v", err)
		}
		mtime, err := parseManifestTime(mtimeField)
		if err != nil {
			return 0, malformedf(rec, "mtime: %v", err)
		}
		entry := Entry{Path: path, Size: size, ModTime: mtime}
		switch typeField {
		case "f":
			entry.Kind = KindFile
		case "l":
			entry.Kind = KindSymlink
		default:
			if len(typeField) != 1 {
				return 0, malformedf(rec, "invalid type %q", typeField)
			}
			entry.Kind = KindSpecial
		}
		if err := emit(entry); err != nil {
			return 0, err
		}
	}
}

// CollectRemoteSourceManifest collects the source mode and records in
// producer order.
func CollectRemoteSourceManifest(r io.Reader) (SourceMode, []Entry, error) {
	var entries []Entry
	mode, err := ParseRemoteSourceManifest(r, func(entry Entry) error {
		entries = append(entries, entry)
		return nil
	})
	if err != nil {
		return 0, nil, err
	}
	if mode == SourceModeFile && len(entries) != 1 {
		return 0, nil, malformedf(0, "single-file source must produce exactly one record, got %d", len(entries))
	}
	return mode, entries, nil
}

// ParseManifest streams manifest records from r, delivering each to emit.
// It stops and returns the first emit error. Malformed input produces a
// record-numbered error wrapping ErrMalformedManifest. An empty stream is a
// valid empty manifest.
func ParseManifest(r io.Reader, emit func(RemoteEntry) error) error {
	if emit == nil {
		return errors.New("discovery: emit callback is nil")
	}
	br := bufio.NewReader(r)
	for rec := 1; ; rec++ {
		path, eof, err := readManifestField(br, MaxManifestPathBytes)
		if err != nil {
			return malformedf(rec, "path: %v", err)
		}
		if eof {
			return nil
		}
		sizeField, eof, err := readManifestField(br, maxManifestNumBytes)
		if err != nil {
			return malformedf(rec, "size: %v", err)
		}
		if eof {
			return malformedf(rec, "truncated: stream ended after the path field")
		}
		mtimeField, eof, err := readManifestField(br, maxManifestNumBytes)
		if err != nil {
			return malformedf(rec, "mtime: %v", err)
		}
		if eof {
			return malformedf(rec, "truncated: stream ended after the size field")
		}

		if err := ValidateRelPath(path); err != nil {
			return malformedf(rec, "path: %v", err)
		}
		size, err := parseManifestSize(sizeField)
		if err != nil {
			return malformedf(rec, "size: %v", err)
		}
		mtime, err := parseManifestTime(mtimeField)
		if err != nil {
			return malformedf(rec, "mtime: %v", err)
		}
		if err := emit(RemoteEntry{Path: path, Size: size, ModTime: mtime}); err != nil {
			return err
		}
	}
}

// CollectManifest parses the manifest from r into a path-keyed map. A path
// appearing twice is rejected as malformed, so downstream consumers never
// see ambiguous metadata.
func CollectManifest(r io.Reader) (map[string]RemoteEntry, error) {
	entries := make(map[string]RemoteEntry)
	rec := 0
	err := ParseManifest(r, func(e RemoteEntry) error {
		rec++
		if _, dup := entries[e.Path]; dup {
			return malformedf(rec, "duplicate record for path %q", e.Path)
		}
		entries[e.Path] = e
		return nil
	})
	if err != nil {
		return nil, err
	}
	return entries, nil
}

func malformedf(rec int, format string, args ...any) error {
	return fmt.Errorf("%w: record %d: %s", ErrMalformedManifest, rec, fmt.Sprintf(format, args...))
}

// readManifestField reads one NUL-terminated field, bounding its length to
// max bytes. It reports eof only when the stream ends cleanly at a field
// boundary; ending mid-field is a truncation error. The delimiter is
// consumed but not included in the result.
func readManifestField(br *bufio.Reader, max int) (field string, eof bool, err error) {
	var buf []byte
	for {
		frag, rerr := br.ReadSlice(0)
		if rerr == nil {
			// A complete field ends with the NUL delimiter; strip it.
			// ErrBufferFull and EOF fragments carry no delimiter.
			frag = frag[:len(frag)-1]
		}
		buf = append(buf, frag...)
		if len(buf) > max {
			return "", false, fmt.Errorf("field exceeds %d bytes", max)
		}
		switch {
		case rerr == bufio.ErrBufferFull:
			continue
		case rerr == io.EOF:
			if len(buf) == 0 {
				return "", true, nil
			}
			return "", false, errors.New("truncated field: missing NUL terminator")
		case rerr != nil:
			return "", false, rerr
		default:
			return string(buf), false, nil
		}
	}
}

// parseManifestSize parses a decimal byte count into an int64, rejecting
// empty, signed, non-numeric, and overflowing values.
func parseManifestSize(s string) (int64, error) {
	if s == "" {
		return 0, errors.New("empty size")
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid size %q", s)
	}
	if n > math.MaxInt64 {
		return 0, fmt.Errorf("size %q overflows int64", s)
	}
	return int64(n), nil
}

// parseManifestTime parses a signed decimal epoch timestamp
// ("SECONDS[.FRACTION]") into a UTC time, as GNU find's %T@ prints it.
// Negative values are pre-epoch instants and are parsed as true signed
// decimals: "-0.5" is half a second before the epoch. GNU find emits up to
// ten fractional digits, one more than nanosecond precision, so anything
// beyond nine is truncated (not rounded) as before.
func parseManifestTime(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, errors.New("empty mtime")
	}
	if dot := strings.IndexByte(s, '.'); dot >= 0 {
		frac := s[dot+1:]
		if len(frac) > 9 {
			// GNU find may print a tenth decimal digit. Validate the complete
			// field before dropping that sub-nanosecond digit; truncating first
			// would incorrectly accept a valid nine-digit prefix followed by
			// garbage. Anything beyond GNU find's one extra digit is malformed.
			if len(frac) != 10 || !isDigits(frac) {
				return time.Time{}, fmt.Errorf("invalid mtime fraction %q", s)
			}
			s = s[:dot+1+9]
		}
	}
	t, err := epochtime.Parse(s)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid mtime %q: %v", s, err)
	}
	return t, nil
}

func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// ManifestExitNoSuchDir is the remote script's exit status when the
// destination directory does not exist. Callers treat it as an
// authoritative empty destination (every source file is new), unlike other
// failures, which leave the destination state unknown.
const ManifestExitNoSuchDir = 42

// ManifestCommand builds the single ssh invocation that streams the
// destination tree manifest on its standard output, using the "ssh" binary
// from PATH and default (both-stack) address resolution.
func ManifestCommand(dest target.Destination) ([]string, error) {
	return ManifestCommandProg("ssh", dest, false)
}

// ManifestCommandProg builds the manifest ssh invocation with an explicit
// ssh program and optional IPv6-only resolution. The result is an argument
// array for direct execution (exec.Command), never a shell command line: no
// local shell is involved and no arguments are concatenated into a local
// shell string.
//
// The remote command tests the destination path and, when it is a
// directory, runs find on it, printing one NUL-delimited record per regular
// file (see the format documentation above); find does not follow symlinks
// by default. A missing destination directory exits with
// ManifestExitNoSuchDir. The destination path is single-quote escaped for
// the remote shell, which ssh always involves on the remote side. The
// remote host needs GNU findutils for -printf; when collection fails,
// callers must plan with unknown (nil) destination metadata, which routes
// every file to rsync.
func ManifestCommandProg(prog string, dest target.Destination, ipv6 bool) ([]string, error) {
	return ManifestCommandProgPort(prog, dest, ipv6, 0)
}

// ManifestCommandProgPort is ManifestCommandProg with an optional explicit
// SSH port. Port zero leaves port selection to ssh_config. opts are extra
// ssh options inserted after -p and before the host (connection
// multiplexing); they are CatSync constants, never operand data.
func ManifestCommandProgPort(prog string, dest target.Destination, ipv6 bool, port int, opts ...string) ([]string, error) {
	argv, err := sshArgv(prog, dest, ipv6, port, opts)
	if err != nil {
		return nil, err
	}
	q := shellQuote(dest.Path)
	script := "if [ -d " + q + " ]; then find " + q + " -type f -printf '%P\\0%s\\0%T@\\0'; else exit " +
		strconv.Itoa(ManifestExitNoSuchDir) + "; fi"
	return append(argv, script), nil
}

// SourceManifestCommandProg builds the single SSH invocation used to
// discover a remote source tree. GNU find emits every non-directory entry,
// including a type byte, so unsupported symlinks and special files are not
// silently omitted. find does not follow symlinks.
func SourceManifestCommandProg(prog string, source target.Destination, ipv6 bool) ([]string, error) {
	return SourceManifestCommandProgPort(prog, source, ipv6, 0)
}

// SourceManifestCommandProgPort is SourceManifestCommandProg with an optional
// explicit SSH port. Port zero leaves port selection to ssh_config. opts are
// extra ssh options placed before the host, as in ManifestCommandProgPort.
func SourceManifestCommandProgPort(prog string, source target.Destination, ipv6 bool, port int, opts ...string) ([]string, error) {
	argv, err := sshArgv(prog, source, ipv6, port, opts)
	if err != nil {
		return nil, err
	}
	q := shellQuote(source.Path)
	// The leading mode record tells the caller whether the operand is a tree
	// ("D", records relative to it) or a single file ("F", one record whose
	// path is the file's base name).
	script := "if [ -d " + q + " ]; then printf 'D\\0'; find " + q + " -mindepth 1 ! -type d -printf '%P\\0%y\\0%s\\0%T@\\0'; " +
		"elif [ -f " + q + " ]; then printf 'F\\0'; find " + q + " -maxdepth 0 ! -type d -printf '%f\\0%y\\0%s\\0%T@\\0'; " +
		"else exit " + strconv.Itoa(ManifestExitNoSuchDir) + "; fi"
	return append(argv, script), nil
}

// MkdirCommandProg builds a single ssh invocation that creates the given
// absolute remote directories (and parents) with mkdir -p. The transfer
// backend does not create missing remote parent directories, so the executor
// issues one batched mkdir for all parents of a stage's files. The result is an
// argument array for direct execution; every directory is single-quote
// escaped for the remote shell. An empty directory list is an error: no
// command means no invocation.
func MkdirCommandProg(prog string, dest target.Destination, ipv6 bool, dirs []string) ([]string, error) {
	return MkdirCommandProgPort(prog, dest, ipv6, 0, dirs)
}

// MkdirCommandProgPort is MkdirCommandProg with an optional explicit SSH
// port. Port zero leaves port selection to ssh_config. opts are extra ssh
// options placed before the host, as in ManifestCommandProgPort.
func MkdirCommandProgPort(prog string, dest target.Destination, ipv6 bool, port int, dirs []string, opts ...string) ([]string, error) {
	if len(dirs) == 0 {
		return nil, errors.New("discovery: mkdir command needs at least one directory")
	}
	argv, err := sshArgv(prog, dest, ipv6, port, opts)
	if err != nil {
		return nil, err
	}
	var b strings.Builder
	b.WriteString("mkdir -p")
	for _, d := range dirs {
		// Absolute paths never begin with '-', so option injection is
		// impossible once the absolute check passes.
		if !strings.HasPrefix(d, "/") || strings.ContainsRune(d, 0) {
			return nil, fmt.Errorf("discovery: mkdir directory %q is not a clean absolute path", d)
		}
		b.WriteByte(' ')
		b.WriteString(shellQuote(d))
	}
	return append(argv, b.String()), nil
}

// EnsureDirCommandProgPort builds one ssh invocation that makes dir exist as
// a real directory or fails without changing anything: an existing non-
// directory (including a symlink) is rejected; a missing path is created
// with mkdir -p. It is used for directory-source destination roots before the
// first transfer write so rsync never has to guess the target type.
func EnsureDirCommandProgPort(prog string, dest target.Destination, ipv6 bool, port int, dir string, opts ...string) ([]string, error) {
	if !strings.HasPrefix(dir, "/") || strings.ContainsRune(dir, 0) {
		return nil, fmt.Errorf("discovery: ensure-dir path %q is not a clean absolute path", dir)
	}
	argv, err := sshArgv(prog, dest, ipv6, port, opts)
	if err != nil {
		return nil, err
	}
	q := shellQuote(dir)
	script := "if [ -L " + q + " ]; then echo 'destination root is a symlink, not a directory' >&2; exit 41; " +
		"elif [ -d " + q + " ]; then :; " +
		"elif [ -e " + q + " ]; then echo 'destination root exists but is not a directory' >&2; exit 41; " +
		"else mkdir -p -- " + q + " || exit 1; fi"
	return append(argv, script), nil
}

// NoPromptProbeCommand is the remote command of NoPromptProbeCommandProgPort.
// It does nothing; the argument only makes the probe recognizable in process
// listings and test scripts.
const NoPromptProbeCommand = "true catsync-no-prompt-probe"

// NoPromptProbeCommandProgPort builds one ssh invocation with
// "-o BatchMode=yes" that runs a no-op remote command. Its success proves
// that the ssh configuration (keys, agent, certificates, known_hosts,
// ProxyJump) authenticates to dest without any interactive input. opts are
// extra ssh options placed after -p, exactly as on the data streams whose
// login the probe stands for (the connection-multiplexing opt-out).
func NoPromptProbeCommandProgPort(prog string, dest target.Destination, ipv6 bool, port int, opts ...string) ([]string, error) {
	argv, err := sshArgv(prog, dest, ipv6, port, opts)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(argv)+3)
	out = append(out, argv[0], "-o", "BatchMode=yes")
	out = append(out, argv[1:]...)
	return append(out, NoPromptProbeCommand), nil
}

// sshArgv builds the leading tokens of an ssh invocation: program,
// optional -6, optional -p PORT, the extra ssh options (connection
// multiplexing; CatSync constants, never operand data), and the [user@]host
// target.
func sshArgv(prog string, dest target.Destination, ipv6 bool, port int, opts []string) ([]string, error) {
	if prog == "" {
		return nil, errors.New("discovery: ssh program is empty")
	}
	if strings.ContainsRune(prog, 0) {
		return nil, errors.New("discovery: ssh program contains a NUL byte")
	}
	if dest.Host == "" {
		return nil, errors.New("discovery: destination host is empty")
	}
	if dest.Path == "" {
		return nil, errors.New("discovery: destination path is empty")
	}
	if !strings.HasPrefix(dest.Path, "/") {
		return nil, fmt.Errorf("discovery: destination path %q is not absolute", dest.Path)
	}
	if strings.ContainsRune(dest.Path, 0) || strings.ContainsRune(dest.Host, 0) || strings.ContainsRune(dest.User, 0) {
		return nil, errors.New("discovery: destination contains a NUL byte")
	}
	who := dest.Host
	if dest.User != "" {
		who = dest.User + "@" + dest.Host
	}
	argv := []string{prog}
	if ipv6 {
		argv = append(argv, "-6")
	}
	if port < 0 || port > 65535 {
		return nil, fmt.Errorf("discovery: SSH port %d is outside 1..65535", port)
	}
	if port != 0 {
		argv = append(argv, "-p", strconv.Itoa(port))
	}
	for _, o := range opts {
		if o == "" || strings.ContainsRune(o, 0) {
			return nil, errors.New("discovery: ssh option is empty or contains a NUL byte")
		}
	}
	argv = append(argv, opts...)
	return append(argv, who), nil
}

// shellQuote renders s as a single POSIX-shell word: wrapped in single
// quotes, with each embedded single quote replaced by the end-quote /
// escaped-quote / reopen-quote sequence. The result carries any byte
// except NUL — spaces, newlines, quotes, and expansions included — as
// literal text.
//
// ShellQuote is the exported form for other packages.
func ShellQuote(s string) string { return shellQuote(s) }

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}
