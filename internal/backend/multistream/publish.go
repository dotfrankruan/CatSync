package multistream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/pkg/sftp"

	"github.com/dotfrankruan/CatSync/internal/backend"
	"github.com/dotfrankruan/CatSync/internal/discovery"
	"github.com/dotfrankruan/CatSync/internal/epochtime"
	"github.com/dotfrankruan/CatSync/internal/process"
)

// Sentinel errors of the publish layer; test with errors.Is.
var (
	// ErrHardlinkUnsupported reports a server without the
	// hardlink@openssh.com extension. PosixRename is never used as a
	// fallback because it would overwrite an existing final path.
	ErrHardlinkUnsupported = errors.New("multistream: server lacks the hardlink@openssh.com extension")
	// ErrPublishConflict reports a final path that exists and cannot be
	// proven to be this transfer's object. It is never overwritten or
	// deleted.
	ErrPublishConflict = errors.New("multistream: final path exists and is not this transfer's object")
)

// sshCommandArgv builds the argv for a controlled remote command:
// ssh [-6] [-p N] [AuxSSHOptions] [-o BatchMode=yes] -T [user@]host cmd...
// (BatchMode with SFTPConfig.NoPrompt) — exec'd without a local shell;
// remote paths in remoteCmd must already be shell-quoted, everything else
// must be constants we formatted. BatchMode follows the multiplexing
// options, so the direct retry RunAux derives from this argv (ControlPath
// set to none) keeps it.
func sshCommandArgv(cfg SFTPConfig, remoteCmd []string) ([]string, error) {
	prog := cfg.Program
	if prog == "" {
		prog = "ssh"
	}
	for _, r := range prog {
		if r == 0 {
			return nil, errors.New("multistream: ssh program contains a NUL byte")
		}
	}
	if err := backend.ValidateDestination(cfg.Dest); err != nil {
		return nil, err
	}
	who := cfg.Dest.Host
	if cfg.Dest.User != "" {
		who = cfg.Dest.User + "@" + cfg.Dest.Host
	}
	argv := []string{prog}
	if cfg.IPv6 {
		argv = append(argv, "-6")
	}
	if cfg.Port < 0 || cfg.Port > 65535 {
		return nil, fmt.Errorf("multistream: ssh port %d is outside 1..65535", cfg.Port)
	}
	if cfg.Port != 0 {
		argv = append(argv, "-p", strconv.Itoa(cfg.Port))
	}
	argv = append(argv, cfg.AuxSSHOptions...)
	if cfg.NoPrompt {
		// Same rule as the pool's sessions: while other connections may be
		// drawing output, these per-file commands must fail, not prompt,
		// also when they fall back from the master to a direct login.
		argv = append(argv, "-o", "BatchMode=yes")
	}
	argv = append(argv, "-T", who)
	return append(argv, remoteCmd...), nil
}

// setRemoteMtime sets the nanosecond mtime of a remote path via GNU touch
// over a controlled ssh command. SFTP v3 cannot express sub-second times.
// The decimal is built from floor-seconds plus a non-negative nanosecond
// fraction, which is correct for pre-epoch times too.
func setRemoteMtime(ctx context.Context, cfg SFTPConfig, p string, mtime time.Time) error {
	if cfg.SetMtime != nil {
		return cfg.gated(ctx, func() error { return cfg.SetMtime(ctx, p, mtime) })
	}
	// A signed decimal epoch timestamp: "-0.5" is half a second before the
	// epoch (time.Unix(-1, 500000000)), never "-1.5".
	dec := epochtime.Format(mtime)
	argv, err := sshCommandArgv(cfg, []string{"touch", "-m", "-d", "@" + dec, discovery.ShellQuote(p)})
	if err != nil {
		return err
	}
	// The remote stderr still reaches cfg.Stderr as before; the copy only
	// feeds the error message.
	var stderr strings.Builder
	var w io.Writer = &stderr
	if cfg.Stderr != nil {
		w = io.MultiWriter(cfg.Stderr, &stderr)
	}
	if err := cfg.runAux(ctx, process.Spec{Name: argv[0], Args: argv[1:], Env: cfg.Env, Stderr: w}); err != nil {
		return remoteTouchError(err, stderr.String())
	}
	return nil
}

// remoteTouchError explains a failed remote "touch -m -d @EPOCH". When the
// remote command ran and exited non-zero, the message names the GNU
// coreutils requirement, because BSD and macOS touch reject the @EPOCH
// form. ssh's own failure (exit 255), a signal, or a cancelled context is
// returned unchanged: touch may never have run.
func remoteTouchError(err error, stderr string) error {
	var exitErr *process.ExitError
	if !errors.As(err, &exitErr) || exitErr.Code <= 0 || exitErr.Code == 255 {
		return err
	}
	detail := ""
	if line := lastLine(stderr); line != "" {
		detail = " (" + line + ")"
	}
	return fmt.Errorf("%w: remote command 'touch -m -d @EPOCH' failed%s; "+
		"the ssh transport needs GNU coreutils touch on the remote host, first in PATH for non-interactive ssh "+
		"(BSD and macOS touch reject -d @EPOCH); the copied data stays in the remote temporary file, so "+
		"'catsync resume' finishes without re-sending it once GNU touch is available, or use --transport daemon", err, detail)
}

// lastLine returns the last non-empty line of s, trimmed and bounded, so a
// login banner before the tool's own message does not hide it.
func lastLine(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	line := strings.TrimSpace(lines[len(lines)-1])
	const maxLen = 200
	if len(line) > maxLen {
		line = strings.ToValidUTF8(line[:maxLen], "") + "..."
	}
	return line
}

// runAux runs one controlled command through cfg.RunAux, which applies the
// login limit to direct logins itself, else process.Run as one login under
// Handshake. touch -m -d @T sets an absolute time, so running it twice is
// harmless.
func (cfg SFTPConfig) runAux(ctx context.Context, spec process.Spec) error {
	if cfg.RunAux != nil {
		return cfg.RunAux(ctx, spec)
	}
	return cfg.gated(ctx, func() error { return process.Run(ctx, spec) })
}

// remoteSameFile runs `test a -ef b` over a controlled ssh command and
// reports whether a and b are the same filesystem object (same inode).
func remoteSameFile(ctx context.Context, cfg SFTPConfig, a, b string) (bool, error) {
	if cfg.SameFile != nil {
		var same bool
		err := cfg.gated(ctx, func() error {
			var err error
			same, err = cfg.SameFile(ctx, a, b)
			return err
		})
		return same, err
	}
	argv, err := sshCommandArgv(cfg, []string{"test", discovery.ShellQuote(a), "-ef", discovery.ShellQuote(b)})
	if err != nil {
		return false, err
	}
	// test -ef is read-only.
	err = cfg.runAux(ctx, process.Spec{Name: argv[0], Args: argv[1:], Env: cfg.Env, Stderr: cfg.Stderr})
	if err == nil {
		return true, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
		return false, nil
	}
	return false, fmt.Errorf("multistream: remote same-inode probe: %w", err)
}

// supportsHardlink reports whether the server advertises the
// hardlink@openssh.com extension.
func supportsHardlink(client *sftp.Client) bool {
	if client == nil {
		return false
	}
	_, ok := client.HasExtension("hardlink@openssh.com")
	return ok
}

// SetRemoteMeta applies permission bits and the exact nanosecond mtime to
// the still-unpublished temporary object. Mode comes only from formatted
// permission bits; the mtime is exact to nanoseconds via GNU touch. chown,
// ACLs, and xattrs are never attempted.
func SetRemoteMeta(ctx context.Context, cfg SFTPConfig, client *sftp.Client, p string, mode os.FileMode, mtime time.Time) error {
	if client == nil {
		return fmt.Errorf("%w: nil sftp client", ErrInvalidRemoteTemp)
	}
	if err := client.Chmod(p, mode.Perm()); err != nil {
		return fmt.Errorf("multistream: set temp permissions: %w", err)
	}
	if err := setRemoteMtime(ctx, cfg, p, mtime); err != nil {
		return fmt.Errorf("multistream: set temp mtime: %w", err)
	}
	return nil
}

// PublishFinal publishes the synced temp object to its final path with
// no-clobber semantics: a hardlink in the same directory, never a
// PosixRename. An existing final path is never overwritten. After the link,
// the final's size (and mtime seconds) are verified.
//
// The temporary object must already be synced, closed, metadata-applied,
// and source-verified.
func PublishFinal(ctx context.Context, cfg SFTPConfig, client *sftp.Client, spec RemoteTempSpec, wantMtime time.Time) error {
	if client == nil {
		return fmt.Errorf("%w: nil sftp client", ErrInvalidRemoteTemp)
	}
	if err := spec.validate(); err != nil {
		return err
	}
	if _, ok := client.HasExtension("hardlink@openssh.com"); !ok {
		return ErrHardlinkUnsupported
	}
	if err := client.Link(spec.TempPath, spec.FinalPath); err != nil {
		// The hardlink is authoritative: a pre-existing final path makes
		// it fail. Lstat only reclassifies the error.
		if _, lerr := client.Lstat(spec.FinalPath); lerr == nil {
			return fmt.Errorf("%w: %s", ErrRemoteFinalExists, spec.FinalPath)
		}
		return fmt.Errorf("multistream: publish hardlink: %w", err)
	}
	fi, err := client.Lstat(spec.FinalPath)
	if err != nil {
		return fmt.Errorf("multistream: verify published final: %w", err)
	}
	if fi.Size() != int64(spec.Size) {
		return fmt.Errorf("%w: published final is %d bytes, want %d", ErrRemoteTempMismatch, fi.Size(), spec.Size)
	}
	// SFTP v3 carries mtime as uint32 seconds: pre-epoch times wrap to
	// post-2106 values on the wire. The exact ns mtime was set via the
	// command channel; here we verify the wire-representable seconds.
	wireSec := uint64(uint32(wantMtime.Unix()))
	if uint64(fi.ModTime().Unix()) != wireSec {
		return fmt.Errorf("%w: published final mtime %d, want %d (wire seconds)", ErrRemoteTempMismatch, fi.ModTime().Unix(), wantMtime.Unix())
	}
	return nil
}

// ProbePublishState resolves the publish state on resume. It reports:
//
//   - published: final exists and is provably the same object as the temp
//     (crash window: hardlink succeeded but the run state was not saved).
//   - conflict: final exists but is not provably our object — refuse.
//
// When final does not exist, it returns (false, nil, nil): the transfer
// continues normally.
func ProbePublishState(ctx context.Context, cfg SFTPConfig, client *sftp.Client, spec RemoteTempSpec) (published bool, err error) {
	_, ferr := client.Lstat(spec.FinalPath)
	if ferr != nil {
		if errors.Is(ferr, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("multistream: lstat final path: %w", ferr)
	}
	// final exists. Prove identity against the temp object.
	if _, terr := client.Lstat(spec.TempPath); terr != nil {
		// No temp to compare against: cannot prove identity. Refuse.
		return false, fmt.Errorf("%w: %s exists and no temp object is available for identity proof", ErrPublishConflict, spec.FinalPath)
	}
	same, err := remoteSameFile(ctx, cfg, spec.TempPath, spec.FinalPath)
	if err != nil {
		return false, err
	}
	if !same {
		return false, fmt.Errorf("%w: %s exists and is not the same object as the temp", ErrPublishConflict, spec.FinalPath)
	}
	return true, nil
}
