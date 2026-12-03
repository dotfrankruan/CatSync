package executor

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"github.com/pkg/sftp"

	"github.com/dotfrankruan/CatSync/internal/backend"
	"github.com/dotfrankruan/CatSync/internal/backend/multistream"
	"github.com/dotfrankruan/CatSync/internal/state"
)

// Native temp cleanup
//
// A native transfer writes a same-directory temporary object
// (".catsync-tmp-<name>-<random>") and publishes it with a no-clobber
// hardlink, so after the publish the temp is an extra name of the final
// file that must be removed. Its path is recorded only in the task's
// checkpoint, and the checkpoint is created before the temp, so:
//
//   - A completed task keeps its checkpoint reference until its temp is
//     gone (completeNativeTask). If the removal cannot happen now, resume's
//     cleanup pass (retireCompletedCheckpoints) reads the temp path from the
//     checkpoint and removes it, and only then clears the reference.
//   - The removal survives an interrupt: the stage's session pool ends with
//     the cancelled context, so a cleanup that finds the context ended dials
//     one BatchMode session (it can never prompt) with a context that
//     ignores the cancellation and is bounded by tempCleanupTimeout.
//   - A restart from scratch (a resume that finds its temp missing or not
//     matching the plan while no chunk was ever recorded) first removes the
//     temp the checkpoint names, so an interrupt while the temp was being
//     created cannot orphan it (discardStaleTemp).
//
// Every removal is checked against the task's final path: only a regular
// file whose name is CatSync's temp name for that final path, in the same
// directory, is ever removed (multistream.RemoveOwnRemoteTemp). The final
// path itself is never touched.

// tempCleanupTimeout bounds the removal of a published transfer's temp once
// the run has been interrupted: long enough for one ssh login and one SFTP
// remove on a slow link, short enough that an interrupt still ends promptly.
const tempCleanupTimeout = 5 * time.Second

// taskFinalPath is the destination path of a task's file (remote POSIX
// path for uploads, local path for downloads).
func (e *Executor) taskFinalPath(t *state.Task) string {
	if e.run.Config.Direction.Effective() == state.DirectionRemoteToLocal {
		return filepath.Join(e.run.Destination.Path, filepath.FromSlash(t.Path))
	}
	return backend.RemotePath(e.run.Destination.Path, t.Path)
}

// markCompleted persists a task's completed status, keeping its checkpoint
// reference. A save failure rolls the in-memory transition back.
func (e *Executor) markCompleted(t *state.Task) error {
	e.runMu.Lock()
	prevStatus, prevErr := t.Status, t.Error
	t.Status = state.StatusCompleted
	t.Error = ""
	e.runMu.Unlock()
	if err := e.saveRun(); err != nil {
		e.runMu.Lock()
		t.Status, t.Error = prevStatus, prevErr
		e.runMu.Unlock()
		return err
	}
	return nil
}

// completeNativeTask records a native task completed after its publish and
// post-checks, then removes its temp, then retires its checkpoint. When the
// temp could not be removed the checkpoint stays referenced, so resume's
// cleanup pass can still find and remove the temp.
func (e *Executor) completeNativeTask(ctx context.Context, sp *stagePool, t *state.Task, tempPath string) error {
	if err := e.markCompleted(t); err != nil {
		return err
	}
	if tempPath != "" && !e.removePublishedTemp(ctx, sp, t, tempPath, true) {
		return nil
	}
	return e.retireCheckpoint(t)
}

// removePublishedTemp removes a completed native task's temp and reports
// whether nothing is left to retry: the temp is gone, or it is not
// CatSync's temp for this task (which is never removed). A failure is a
// warning; the published final is unaffected. survive lets the removal
// outlive a cancelled context (see removeRemoteOwnTemp); resume's own
// cleanup pass does not use it, because the checkpoint reference it keeps
// lets the next resume retry.
func (e *Executor) removePublishedTemp(ctx context.Context, sp *stagePool, t *state.Task, tempPath string, survive bool) bool {
	final := e.taskFinalPath(t)
	var err error
	if e.run.Config.Direction.Effective() == state.DirectionRemoteToLocal {
		err = multistream.RemoveOwnLocalTemp(final, tempPath)
	} else {
		err = e.removeRemoteOwnTemp(ctx, sp, final, tempPath, survive)
	}
	if err == nil {
		return true
	}
	stage := "native"
	if sp != nil {
		stage = sp.stage
	}
	if errors.Is(err, multistream.ErrNotOwnTemp) {
		e.warnf("%s: not removing %s: %v (the published file is unaffected)", stage, tempPath, err)
		return true
	}
	e.warnf("%s: remove temp %s: %v (the published file is unaffected; a later 'catsync resume' removes it)", stage, tempPath, err)
	return false
}

// removeRemoteOwnTemp removes a remote temp on a pool session when sp is
// set and the context is live, on a new session otherwise, and, with
// survive, on one bounded, non-prompting session once the context has
// ended.
func (e *Executor) removeRemoteOwnTemp(ctx context.Context, sp *stagePool, final, tempPath string, survive bool) error {
	rm := func(c *sftp.Client) error { return multistream.RemoveOwnRemoteTemp(c, final, tempPath) }
	if !multistream.IsOwnRemoteTemp(final, tempPath) {
		// Refused before any connection is made.
		return fmt.Errorf("%w: %q for %q", multistream.ErrNotOwnTemp, tempPath, final)
	}
	var cfg multistream.SFTPConfig
	switch {
	case sp != nil:
		cfg = sp.cfg
		if ctx.Err() == nil {
			err := sp.withClient(ctx, rm)
			if err == nil || ctx.Err() == nil {
				return err
			}
		}
	case e.remote != nil:
		cfg = e.remote.SFTPConfig()
		if ctx.Err() == nil {
			err := cfg.WithClient(ctx, rm)
			if err == nil || ctx.Err() == nil {
				return err
			}
		}
	default:
		if _, err := e.ensureRemote(ctx); err != nil {
			return err
		}
		return e.remote.SFTPConfig().WithClient(ctx, rm)
	}
	if !survive {
		return fmt.Errorf("multistream: temp cleanup interrupted: %w", ctx.Err())
	}
	// Interrupted after the final was published and its completion
	// recorded: the pool's sessions ended with the context. One session
	// that ignores the cancellation, cannot prompt, and gives up after
	// tempCleanupTimeout.
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), tempCleanupTimeout)
	defer cancel()
	cfg.NoPrompt = true
	cfg.Admit, cfg.OnEvent = nil, nil
	if err := cfg.WithClient(cctx, rm); err != nil {
		return fmt.Errorf("after the interruption: %w", err)
	}
	return nil
}

// discardStaleTemp removes the temp a checkpoint names before a transfer
// restarts from scratch (no chunk was ever recorded, and the temp is
// missing or does not match the plan, for example because an interrupt
// arrived while it was being created). Without it the restart would write
// a new temp and orphan the old one. A path that is not CatSync's temp for
// this file is left alone (warned), and the restart goes on with a new
// random temp name.
func (e *Executor) discardStaleTemp(ctx context.Context, pool *multistream.SessionPool, final, tempPath string) error {
	if tempPath == "" {
		return nil
	}
	var err error
	if e.run.Config.Direction.Effective() == state.DirectionRemoteToLocal {
		err = multistream.RemoveOwnLocalTemp(final, tempPath)
	} else {
		var l *multistream.Lease
		l, err = pool.AcquireFirst(ctx)
		if err == nil {
			err = multistream.RemoveOwnRemoteTemp(l.Primary(), final, tempPath)
			l.Release()
		}
	}
	if errors.Is(err, multistream.ErrNotOwnTemp) {
		e.warnf("restart of %s: not removing %s: %v", final, tempPath, err)
		return nil
	}
	return err
}

// restartable reports whether a resume that failed with err may restart
// the transfer from scratch: nothing was ever recorded in its checkpoint,
// and its temp is missing or does not match the plan.
func restartable(err error, ck *multistream.Checkpoint) bool {
	return err != nil && ck != nil && len(ck.Completed) == 0 && isMissingTemp(err)
}
