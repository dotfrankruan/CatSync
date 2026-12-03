//go:build unix

package executor

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/daemon"
	"github.com/dotfrankruan/CatSync/internal/daemon/protocol"
	"github.com/dotfrankruan/CatSync/internal/state"
	"github.com/dotfrankruan/CatSync/internal/target"
)

// TestDaemonOverlapWithinBudgetAndHandshakeLimit: the daemon transport
// never prompts, so its new-file stages always overlap. A real catsyncd
// that allows only 4 TLS handshakes in progress at once (and closes any
// connection past that) serves parallel-rsync batches (one exec channel
// each) and a native-large pool of --streams 4 at the same time. The
// run-wide login limit is min(4, 4/2) = 2, so no connection is refused,
// no ramp is cut short, the connection budget is respected, and the result
// is byte-exact, in both directions.
func TestDaemonOverlapWithinBudgetAndHandshakeLimit(t *testing.T) {
	sftpPath := daemon.ResolveSFTPPath("")
	rsyncPath := daemon.ResolveRsyncPath("")
	if sftpPath == "" || rsyncPath == "" {
		t.Skip("sftp-server or rsync is not installed")
	}
	exe := realCatsyncBinary(t)
	oldExe := catsyncExecutable
	catsyncExecutable = func() (string, error) { return exe, nil }
	t.Cleanup(func() { catsyncExecutable = oldExe })
	limits := protocol.Limits{MaxSFTPConns: 16, MaxExecConns: 8, MaxControlConns: 8, MaxPendingHandshake: 4, MaxConns: 64}
	tr := &inProcDaemonTransport{t: t, sftpPath: sftpPath, rsyncPath: rsyncPath, limits: limits}
	installDaemonTransport(t, tr)

	for _, direction := range []target.Direction{target.LocalToRemote, target.RemoteToLocal} {
		t.Run(string(direction), func(t *testing.T) {
			src := t.TempDir()
			mtime := time.Unix(1_700_500_000, 222_333_444)
			var names []string
			for i := 0; i < 6; i++ {
				// 40 KiB against a 64 KiB threshold: one file per batch.
				name := fmt.Sprintf("d%d/small-%d.txt", i%2, i)
				writeDaemonFile(t, filepath.Join(src, filepath.FromSlash(name)), 40<<10, mtime)
				names = append(names, name)
			}
			for i := 0; i < 2; i++ {
				name := fmt.Sprintf("d%d/big-%d.bin", i, i)
				writeDaemonFile(t, filepath.Join(src, filepath.FromSlash(name)), 3<<20, mtime)
				names = append(names, name)
			}
			dst := filepath.Join(t.TempDir(), "dst")
			local, remote := src, dst
			if direction == target.RemoteToLocal {
				local, remote = dst, src
			}
			cfg := daemonTestConfig(t, direction, local, remote, state.BackendAuto, 3, 4)
			cfg.LargeThreshold = 64 << 10
			var stderr bytes.Buffer
			cfg.Stderr = &stderr
			log := &stageLog{}
			overlapped := false
			budgetUsed, budgetPeak := -1, -1
			loginLimit, loginPeak := -1, -1
			run, err := syncWith(context.Background(), cfg, func(e *Executor) {
				withStageLog(log, false)(e)
				e.overlapDoneHook = func(used, peak int) { overlapped, budgetUsed, budgetPeak = true, used, peak }
				e.overlapLoginsHook = func(l, p int) { loginLimit, loginPeak = l, p }
			})
			if err != nil {
				t.Fatalf("Sync: %v (stderr %q)", err, stderr.String())
			}
			if run.Status != state.StatusCompleted {
				t.Fatalf("run = %s (%q)", run.Status, run.Error)
			}
			if !overlapped {
				t.Fatal("the daemon transport's stages did not overlap")
			}
			if !log.at(t, "native-large", "start").Before(log.at(t, "parallel-rsync", "end")) {
				t.Error("native-large did not start while parallel-rsync ran")
			}
			if budgetUsed != 0 || budgetPeak < 2 || budgetPeak > overlapBudget(cfg.Jobs, cfg.Streams) {
				t.Errorf("budget used %d, peak %d; want 0 and 2..%d", budgetUsed, budgetPeak, overlapBudget(cfg.Jobs, cfg.Streams))
			}
			if want := daemonDialConcurrency(limits, "tcp"); loginLimit != want || loginPeak < 1 || loginPeak > want {
				t.Errorf("login limit %d, peak %d; want limit %d and a peak within it", loginLimit, loginPeak, want)
			}
			for _, bad := range []string{"could not add SFTP session", "rsync batch failed", "starting the batch again"} {
				if strings.Contains(stderr.String(), bad) {
					t.Errorf("stderr reports %q: %s", bad, stderr.String())
				}
			}
			for _, name := range names {
				requireFileEqual(t, filepath.Join(src, filepath.FromSlash(name)), filepath.Join(dst, filepath.FromSlash(name)))
			}
			if _, err := os.Stat(filepath.Join(dst, ".catsync-rsync-partial")); err == nil {
				t.Error("rsync partial directory left behind")
			}
		})
	}
}
