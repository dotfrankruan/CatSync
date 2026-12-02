package executor

import (
	"context"
	"fmt"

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

// startSSHMux starts the run's private multiplexing master once, for the
// SSH transport only. The daemon transport needs no master: its auxiliary
// operations are RPCs and its single bootstrap ssh is left untouched.
//
// A master that cannot start is not an error: the warning names the cause
// and every auxiliary command connects directly, exactly as with
// --ssh-mux off. Any authentication problem then surfaces from the real
// command with its usual classification.
func (e *Executor) startSSHMux(ctx context.Context) {
	if e.muxTried {
		return
	}
	e.muxTried = true
	if e.sshMuxMode() != sshmux.ModeAuto || !sshmux.Supported() || e.effectiveTransport() != "ssh" {
		return
	}
	endpoint := e.remoteEndpoint()
	m, err := sshmux.Start(ctx, sshmux.Config{
		Program: e.progs.ssh(),
		User:    endpoint.User,
		Host:    endpoint.Host,
		Port:    e.effectivePort(),
		IPv6:    e.effectiveIPv6(),
		Env:     e.cfg.Env,
		Stderr:  e.stderr,
		BaseDir: sshMuxBaseDir,
	})
	if err != nil {
		if ctx.Err() == nil {
			e.warnf("ssh connection sharing is unavailable, so each auxiliary ssh command opens its own connection: %v", err)
		}
		return
	}
	e.mux = m
}

// sshMuxBaseDir overrides the control directory parent in tests; empty
// selects sshmux's short default (/tmp).
var sshMuxBaseDir = ""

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
// that endpoint, nothing otherwise (direct connection).
func (e *Executor) auxSSHOptions(dest target.Destination) []string {
	if e.mux == nil || !e.mux.Serves(dest.User, dest.Host) {
		return nil
	}
	return e.mux.ClientOptions()
}

// streamSSHOptions returns the options every parallel data stream (SFTP
// session, rsync -e) carries: the explicit multiplexing opt-out in auto
// mode on Unix, nothing otherwise.
func (e *Executor) streamSSHOptions() []string {
	return sshmux.StreamOptions(e.sshMuxMode())
}
