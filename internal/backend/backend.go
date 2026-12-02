// Package backend holds the configuration and helpers shared by CatSync's
// external transfer backends. The backends themselves live in the
// subpackages:
//
//   - internal/backend/rsync: the conservative correctness fallback; it
//     transfers a disjoint set of relative paths with archive semantics and
//     never deletes. The native small-file stage also drives this package,
//     once per disjoint batch with --no-implied-dirs.
//   - internal/backend/multistream: the native large-file backend over
//     system-SSH SFTP sessions with checkpoint/resume (no external tool).
//
// Every backend executes through internal/process with argument arrays —
// no shell is involved locally — and honors context cancellation.
package backend

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode"

	"github.com/dotfrankruan/CatSync/internal/target"
)

// ErrAuthentication marks a failure that is an SSH authentication problem
// (expired certificate, rejected key, exhausted agent identities) rather than
// a network or transfer error. Callers use it to offer re-authentication
// instead of failing the run.
var ErrAuthentication = errors.New("ssh: authentication failed")

// authFailureMarkers are the ssh/rsync stderr fragments that identify an
// authentication failure. They are matched case-insensitively.
var authFailureMarkers = []string{
	"permission denied",
	"authentication failed",
	"too many authentication failures",
	"no such identity",
	"certificate invalid",
	"certificate has expired",
	"host key verification failed",
}

// AuthFailure reports whether stderr describes an SSH authentication failure:
// the class of error where the credentials (for example a short-lived
// certificate) must be renewed before another connection can succeed.
func AuthFailure(stderr string) bool {
	if stderr == "" {
		return false
	}
	lower := strings.ToLower(stderr)
	for _, marker := range authFailureMarkers {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

// SSH carries the SSH transport options honored by the backends.
type SSH struct {
	// IPv6 restricts connections to IPv6 (rsync transport "ssh -6").
	IPv6 bool
	// Port selects an explicit SSH server port. Zero delegates port
	// selection to the system ssh configuration.
	Port int
	// Program overrides the ssh executable used as rsync's remote shell
	// (-e). Empty means the default "ssh". The value becomes the first
	// token of rsync's -e value and is therefore restricted by
	// ValidateTransport to a single whitespace-free token.
	Program string
	// Options are extra ssh options appended to rsync's -e value after
	// -p (the connection-multiplexing opt-out for data streams). They are
	// CatSync constants; ValidateTransport rejects tokens rsync's
	// whitespace splitting could not carry.
	Options []string
	// BatchMode appends "-o BatchMode=yes" after Options, so ssh fails
	// instead of asking for a password, passphrase, PIN, or host-key
	// confirmation. The executor sets it only while transfer stages
	// overlap.
	BatchMode bool
}

// RsyncTransport renders the rsync -e (remote shell) value: the transport
// program ("ssh" by default), " -6" when IPv6 is requested, " -p N" for an
// explicit port, then Options and " -o BatchMode=yes" when set. The value
// is a fixed token sequence chosen by CatSync, never file or destination
// data; Program is vetted by ValidateTransport so rsync's whitespace
// splitting of the transport command cannot be influenced by operands.
func (s SSH) RsyncTransport() string {
	prog := s.Program
	if prog == "" {
		prog = "ssh"
	}
	transport := prog
	if s.IPv6 {
		transport += " -6"
	}
	if s.Port != 0 {
		transport += " -p " + strconv.Itoa(s.Port)
	}
	if len(s.Options) > 0 {
		transport += " " + strings.Join(s.Options, " ")
	}
	if s.BatchMode {
		transport += " -o BatchMode=yes"
	}
	return transport
}

// ValidateTransport checks that the ssh program override can be represented
// in rsync's -e value, which rsync splits on whitespace without quote
// interpretation. A value containing whitespace or control characters
// would be silently mis-split into a different command, and a leading dash
// could be mistaken for an option, so both are refused as configuration
// errors instead.
func (s SSH) ValidateTransport() error {
	if s.Port < 0 || s.Port > 65535 {
		return fmt.Errorf("backend: ssh port %d is outside 1..65535", s.Port)
	}
	for _, o := range s.Options {
		if o == "" || strings.ContainsFunc(o, func(r rune) bool {
			return unicode.IsSpace(r) || unicode.IsControl(r)
		}) {
			return fmt.Errorf("backend: ssh option %q is empty or contains whitespace or control characters, which rsync's -e value cannot represent", o)
		}
	}
	prog := s.Program
	if prog == "" {
		return nil
	}
	if strings.ContainsRune(prog, 0) {
		return errors.New("backend: ssh program contains a NUL byte")
	}
	if strings.HasPrefix(prog, "-") {
		return fmt.Errorf("backend: ssh program %q must not begin with '-'", prog)
	}
	if strings.ContainsFunc(prog, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) {
		return fmt.Errorf("backend: ssh program %q contains whitespace or control characters, which rsync's -e value cannot represent", prog)
	}
	return nil
}

// ValidateDestination checks a destination for backend command use: host
// and path are present, the path is absolute, no field carries a NUL byte,
// and the rendered operand never begins with '-'. A leading dash would let
// an option parser mistake the operand for flags; backends reject such
// destinations explicitly instead of hoping the tool tolerates them.
func ValidateDestination(dest target.Destination) error {
	if dest.Host == "" {
		return errors.New("backend: destination host is empty")
	}
	if dest.Path == "" {
		return errors.New("backend: destination path is empty")
	}
	if !strings.HasPrefix(dest.Path, "/") {
		return fmt.Errorf("backend: destination path %q is not absolute", dest.Path)
	}
	for _, field := range []struct {
		name, value string
	}{
		{"user", dest.User}, {"host", dest.Host}, {"path", dest.Path},
	} {
		if strings.ContainsRune(field.value, 0) {
			return fmt.Errorf("backend: destination %s contains a NUL byte", field.name)
		}
	}
	if operand := dest.String(); strings.HasPrefix(operand, "-") {
		return fmt.Errorf("backend: destination operand %q begins with '-'; refusing to build a command a tool could parse as options", operand)
	}
	return nil
}

// RemotePath joins an absolute remote base path with a slash-separated
// relative path, e.g. ("/dest", "a/b.bin") -> "/dest/a/b.bin".
func RemotePath(base, rel string) string {
	return strings.TrimSuffix(base, "/") + "/" + rel
}
