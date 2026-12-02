package executor

import (
	"context"
	"fmt"
	"strings"

	"github.com/pkg/sftp"

	"github.com/dotfrankruan/CatSync/internal/backend/multistream"
	"github.com/dotfrankruan/CatSync/internal/benchtiming"
	"github.com/dotfrankruan/CatSync/internal/state"
)

// nativePoolSessions is the size of one native stage's shared SFTP session
// pool: enough sessions for every file that can run at once to get its full
// --streams (min(files, jobs) × streams), capped at MaxSFTPStreams. Every
// file of the stage leases its sessions from this one pool, and the probe
// and cleanup steps use pool sessions too, so the stage never holds more
// live SFTP sessions than this number.
func nativePoolSessions(files, jobs, streams int) int {
	if files <= 0 {
		return 0
	}
	n := min(files, max(jobs, 1)) * max(streams, 1)
	return min(n, multistream.MaxSFTPStreams)
}

// stagePool is one native stage's shared session pool.
type stagePool struct {
	pool  *multistream.SessionPool
	cfg   multistream.SFTPConfig
	stage string
	rec   *benchtiming.Recorder
}

// newStagePool creates the shared pool for a native stage of files tasks
// using streams sessions per file. No session is dialed until the first
// lease. The pool is told how many file leases to expect (files, at most
// --jobs at once), so the first files cannot take the sessions the next
// ones need. The returned pool must be closed with close.
func (e *Executor) newStagePool(ctx context.Context, stage string, files, streams int) (*stagePool, error) {
	sp := &stagePool{stage: stage, rec: benchtiming.Open()}
	cfg := e.remote.SFTPConfig()
	cfg.OnEvent = sp.onEvent(e)
	if ov := e.overlap; ov != nil {
		// Overlapping stages: every session waits for a slot in the run's
		// connection budget, and none may prompt.
		cfg.Admit = ov.admitFor(stage)
		cfg.NoPrompt = ov.noPrompt
	}
	sp.cfg = cfg
	pool, err := multistream.NewSessionPool(ctx, cfg, nativePoolSessions(files, e.run.Config.Jobs, streams))
	if err != nil {
		_ = sp.rec.Close()
		return nil, err
	}
	pool.ExpectLeases(files, max(e.run.Config.Jobs, 1))
	sp.pool = pool
	return sp, nil
}

// onEvent records timing events (when CATSYNC_BENCH_TIMING is set) and
// reports pool degradation, which never fails a file by itself.
func (sp *stagePool) onEvent(e *Executor) func(multistream.SessionEvent) {
	prefix := strings.ReplaceAll(sp.stage, "-", "_")
	return func(ev multistream.SessionEvent) {
		if e.sessionEventHook != nil {
			e.sessionEventHook(sp.stage, ev)
		}
		if sp.rec != nil {
			name := prefix + "_" + ev.Kind.String()
			if ev.Session >= 0 {
				name = fmt.Sprintf("%s_sftp_session_%d_%s", prefix, ev.Session, ev.Kind)
			}
			sp.rec.Record(name, ev.Session, ev.Elapsed)
		}
		switch ev.Kind {
		case multistream.EventDialFailed:
			// A failed first session fails the files waiting for it, with
			// the cause. A failed BatchMode probe selects the eager ramp:
			// say so before it dials, because ssh may now prompt once per
			// session (before any file starts). A ramp failure only
			// degrades the pool.
			switch {
			case ev.Probe:
				if rest := sp.pool.Size() - 1; rest > 0 {
					e.warnf("%s: ssh could not log in without input (%v); opening the other %d SFTP session(s) now, before any file starts, so ssh may ask for a password, passphrase, or security-key touch for each", sp.stage, ev.Err, rest)
				}
			case ev.Ramp:
				e.warnf("%s: could not add SFTP session %d (%v); continuing with fewer sessions", sp.stage, ev.Session, ev.Err)
			}
		case multistream.EventSessionLost:
			e.warnf("%s: SFTP session %d ended (%v); it will not be reused", sp.stage, ev.Session, ev.Err)
		case multistream.EventHandleJoinFailed:
			e.warnf("%s: a file could not use SFTP session %d (%v); it continues on its other sessions", sp.stage, ev.Session, ev.Err)
		}
	}
}

// close stops any background dial and reaps every session. A teardown
// error happens after every file of the stage has returned, so it cannot
// change a file's outcome; it is reported as a warning.
func (sp *stagePool) close(e *Executor) {
	if sp == nil {
		return
	}
	if err := sp.pool.Close(); err != nil {
		e.warnf("%s: closing SFTP sessions: %v", sp.stage, err)
	}
	_ = sp.rec.Close()
}

// withClient runs fn on one pool session. It needs only the pool's first
// session (AcquireFirst), so a routing decision never dials the rest of the
// pool.
func (sp *stagePool) withClient(ctx context.Context, fn func(*sftp.Client) error) error {
	l, err := sp.pool.AcquireFirst(ctx)
	if err != nil {
		return err
	}
	defer l.Release()
	if err := fn(l.Primary()); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("multistream: sftp sessions interrupted: %w", err)
	}
	return nil
}

// warmStagePool readies the pool after the stage's routing decisions and
// before any file of the stage starts (multistream.SessionPool.Warm): in
// background mode that is the first session plus the BatchMode probe; in
// eager mode every session is dialed here, so an ssh configuration that
// needs input prompts before per-file progress output begins, never while
// files copy. Like a failed hardlink probe, a failed first dial fails every
// task of the stage with its cause (checkpoints are kept; the run stays
// resumable, and an authentication cause still triggers the stage's
// re-authentication retry).
func (e *Executor) warmStagePool(ctx context.Context, sp *stagePool, tasks []*state.Task) error {
	err := sp.pool.Warm(ctx)
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if ferr := e.failBatch(tasks, fmt.Sprintf("%s: cannot open SFTP sessions: %v", sp.stage, err)); ferr != nil {
		return ferr
	}
	return fmt.Errorf("%s: cannot open SFTP sessions: %w", sp.stage, err)
}

// probeHardlinkWith checks, on the pool's first session instead of a
// dedicated one, whether the server supports the hardlink@openssh.com
// extension required for no-clobber publish; the answer and the error
// semantics are the same. It dials no other session, so a stage that falls
// back to rsync costs one SFTP login (one prompt for a password user).
func (e *Executor) probeHardlinkWith(ctx context.Context, sp *stagePool) (bool, error) {
	ok := false
	err := sp.withClient(ctx, func(c *sftp.Client) error {
		_, ok = c.HasExtension("hardlink@openssh.com")
		return nil
	})
	if err != nil {
		return false, err
	}
	return ok, nil
}

// removeRemoteTempWith is removeRemoteTemp on a pool session.
func (e *Executor) removeRemoteTempWith(ctx context.Context, sp *stagePool, tempPath string) {
	if tempPath == "" {
		return
	}
	err := sp.withClient(ctx, func(c *sftp.Client) error {
		return c.Remove(tempPath)
	})
	if err != nil {
		e.warnf("%s: remove remote temp %s: %v (the published file is unaffected; clean up manually or rerun)", sp.stage, tempPath, err)
	}
}
