//go:build unix

package executor

import (
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/dotfrankruan/CatSync/internal/state"
)

// TestProgressCountsRsyncFilesDone: files sent by rsync (the parallel
// small-file batches and the conservative rsync stage) count as done in the
// progress display, like files sent by the native stages. Before, only
// native files were counted, so a finished run showed "files 10/117 done".
func TestProgressCountsRsyncFilesDone(t *testing.T) {
	for _, tc := range []struct {
		name    string
		backend state.Backend
		verify  string
	}{
		{"parallel-rsync/verify-none", state.BackendFPSync, state.VerifyNone},
		{"parallel-rsync/verify-size", state.BackendFPSync, state.VerifySize},
		{"rsync/verify-none", state.BackendRsync, state.VerifyNone},
		{"rsync/verify-size", state.BackendRsync, state.VerifySize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			const n = 5
			var recs []string
			for i := 0; i < n; i++ {
				name := fmt.Sprintf("f%d.txt", i)
				h.writeSrc(name, 100+i)
				recs = append(recs, h.newFileRecord(name))
			}
			post := h.writeManifest("post", manifestContent(recs...))
			h.scriptSSHFreshDest(post)
			h.writeScript("rsync", "exit=0")
			cfg := h.config()
			cfg.Backend = tc.backend
			cfg.Verify = tc.verify
			cfg.Progress = true
			cfg.ProgressTerminal = false
			cfg.Stderr = io.Discard
			var ex *Executor
			run, err := syncWith(context.Background(), cfg, func(e *Executor) { ex = e })
			if err != nil {
				t.Fatalf("Sync: %v", err)
			}
			if run.Status != state.StatusCompleted {
				t.Fatalf("run = %s (%q)", run.Status, run.Error)
			}
			if ex.progress == nil {
				t.Fatal("no progress reporter")
			}
			snap := ex.progress.Snapshot()
			if snap.FilesDone != n || snap.FilesTotal != n {
				t.Errorf("progress files %d/%d done, want %d/%d", snap.FilesDone, snap.FilesTotal, n, n)
			}
		})
	}
}
