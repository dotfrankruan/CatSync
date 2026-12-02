package executor

import (
	"context"
	"fmt"
	"time"

	"github.com/dotfrankruan/CatSync/internal/process"
	"github.com/dotfrankruan/CatSync/internal/sshmux"
	"github.com/dotfrankruan/CatSync/internal/target"
)

// sshMuxMode resolves Config.SSHMux; empty means off, so library callers
// that predate the option keep their exact ssh argv.
func (e *Executor) sshMuxMode() string {
	if e.cfg.SSHMux == "" {
		return sshmux.ModeOff
	}
	return e.cfg.SSHMux
}

// effectiveSSHMux is the mode this run actually uses: the configured one
// until startSSHMux has decided, then its decision. startSSHMux downgrades
// auto to off for dry runs, when ssh -G fails, and when ssh_config already
// gives the host a ControlPath (the user's own connection sharing).
func (e *Executor) effectiveSSHMux() string {
	if e.muxTried {
		return e.muxMode
	}
	return e.sshMuxMode()
}

// startSSHMux decides connection sharing once per run, for the SSH
// transport only, and starts the private master when it applies. The
// daemon transport needs no master: its auxiliary operations are RPCs and
// its single bootstrap ssh is left untouched.
//
// Before starting anything it reads the effective ssh_config with
// "ssh -G", which never connects:
//   - ssh -G fails (not OpenSSH, or a broken ssh_config): connection sharing
//     is off for the run, exactly as with --ssh-mux off.
//   - ssh_config sets a ControlPath for the host: the user already shares
//     connections (often because each authentication costs an MFA prompt,
//     a hardware-key touch, or a bastion hop). CatSync keeps that
//     behavior: no private master, and data streams are not opted out.
//   - otherwise the private master starts, with ConnectTimeout added only
//     when ssh_config sets none.
//
// A master that cannot start is not an error: the warning names the cause
// and every auxiliary command connects directly, as with --ssh-mux off.
// Any authentication problem then surfaces from the real command with its
// usual classification.
func (e *Executor) startSSHMux(ctx context.Context) {
	if e.muxTried {
		return
	}
	e.muxTried = true
	e.muxMode = e.sshMuxMode()
	if e.muxMode != sshmux.ModeAuto || !sshmux.Supported() || e.effectiveTransport() != "ssh" {
		return
	}
	if e.cfg.DryRun {
		// A dry run transfers nothing; like plan, it never starts a master.
		e.muxMode = sshmux.ModeOff
		return
	}
	endpoint := e.remoteEndpoint()
	cfg := sshmux.Config{
		Program:    e.progs.ssh(),
		User:       endpoint.User,
		Host:       endpoint.Host,
		Port:       e.effectivePort(),
		IPv6:       e.effectiveIPv6(),
		Env:        e.cfg.Env,
		Stderr:     e.stderr,
		BaseDir:    sshMuxBaseDir,
		MaxClients: sshMuxMaxClients,
		Keepalive:  sshMuxKeepalive,
		Warn:       func(msg string) { e.warnf("%s", msg) },
	}
	settings, err := sshmux.Probe(ctx, cfg)
	if err != nil {
		e.muxMode = sshmux.ModeOff
		if ctx.Err() == nil {
			e.warnf("ssh connection sharing is off for this run because the ssh configuration could not be read: %v", err)
		}
		return
	}
	if settings.UserMaster() {
		e.muxMode = sshmux.ModeOff
		e.warnf("ssh_config sets ControlPath %s for %s, so catsync uses your own ssh connection sharing as configured: "+
			"it starts no private master and does not opt data streams out, and parallel streams share your master's single connection "+
			"(--ssh-mux off does the same without this notice)", settings.ControlPath, endpoint.Host)
		return
	}
	if !settings.HasConnectTimeout() {
		cfg.ConnectTimeout = sshmux.DefaultConnectTimeout
	}
	m, err := sshmux.Start(ctx, cfg)
	if err != nil {
		if ctx.Err() == nil {
			e.warnf("ssh connection sharing is unavailable, so each short ssh command opens its own connection and may prompt for credentials: %v", err)
		}
		return
	}
	e.mux = m
}

// Test hooks; zero values select sshmux's defaults.
var (
	// sshMuxBaseDir overrides the control directory parent; empty selects
	// sshmux's short default (/tmp).
	sshMuxBaseDir = ""
	// sshMuxMaxClients overrides sshmux.DefaultMaxClients.
	sshMuxMaxClients = 0
	// sshMuxKeepalive overrides the master's keepalive interval.
	sshMuxKeepalive time.Duration
)

// closeSSHMux stops the master (ssh -O exit) and removes its control
// directory. It runs from closeRemote, which every entry point defers, so
// it covers success, failure, and cancellation alike.
func (e *Executor) closeSSHMux(ctx context.Context) {
	if e.mux == nil {
		return
	}
	if err := e.mux.Close(ctx); err != nil {
		e.warnf("%v", fmt.Errorf("ssh connection sharing cleanup: %w", err))
	}
	e.mux = nil
}

// auxSSHOptions returns the multiplexing options for one short auxiliary
// ssh command to dest: the master's client options when a master serves
// that endpoint, nothing otherwise (direct connection). Commands built
// with them must run through runAux.
func (e *Executor) auxSSHOptions(dest target.Destination) []string {
	if e.mux == nil || !e.mux.Serves(dest.User, dest.Host) {
		return nil
	}
	return e.mux.ClientOptions()
}

// runAux runs one short auxiliary ssh command. Commands that use the
// master go through sshmux's concurrency cap and direct-connection retry;
// everything else runs as before. Every caller's remote command is
// idempotent or read-only, which the retry requires: manifest and source
// discovery (find), mkdir -p, the destination-root check (test, mkdir -p),
// hash-tool detection and SHA-256 batches (read-only), touch -m -d @T
// (absolute time), test -ef, and the find-based source identity.
//
// While stages overlap, a command that connects directly (no master, a
// master given up, or the direct retry after a mux failure) is one login
// and waits for a slot of the run-wide login limit (gateLogin); a command
// that runs as a session on the live master makes no login and takes no
// slot. Callers therefore never wrap runAux in gateLogin themselves (see
// gateRemoteOp). BatchMode, which noPromptArgv and the multistream
// helpers add during overlap, is part of spec.Args and so also reaches
// the direct retry.
func (e *Executor) runAux(ctx context.Context, spec process.Spec) error {
	return e.mux.RunGated(ctx, spec, e.gateLogin)
}

// streamSSHOptions returns the options every parallel data stream (SFTP
// session, rsync -e) carries: the explicit multiplexing opt-out when this
// run's effective mode is auto on Unix, nothing otherwise.
func (e *Executor) streamSSHOptions() []string {
	return sshmux.StreamOptions(e.effectiveSSHMux())
}
