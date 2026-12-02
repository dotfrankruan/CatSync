//go:build unix

package e2e

import (
	"crypto/rand"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/backend/rsync"
)

// sshEvent is one CATSYNC_SSHH_TRACK line.
type sshEvent struct {
	start bool
	pid   int
	at    int64
	kind  string
}

func readSSHTrack(t *testing.T, path string) []sshEvent {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatal(err)
	}
	var out []sshEvent
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		f := strings.Fields(line)
		if len(f) != 4 {
			continue
		}
		pid, _ := strconv.Atoi(f[1])
		at, _ := strconv.ParseInt(f[2], 10, 64)
		out = append(out, sshEvent{start: f[0] == "start", pid: pid, at: at, kind: f[3]})
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].at < out[j].at })
	return out
}

// transferConcurrency reports the peak number of live rsync plus SFTP ssh
// connections, and whether an rsync connection and an SFTP connection were
// ever live at the same time.
func transferConcurrency(events []sshEvent) (peak int, mixed bool) {
	live := map[string]int{}
	for _, ev := range events {
		if ev.kind != "rsync" && ev.kind != "sftp" {
			continue
		}
		if ev.start {
			live[ev.kind]++
		} else {
			live[ev.kind]--
		}
		peak = max(peak, live["rsync"]+live["sftp"])
		if live["rsync"] > 0 && live["sftp"] > 0 {
			mixed = true
		}
	}
	return peak, mixed
}

// writeOverlapTree writes many small files (three rsync batches at a 1 MiB
// threshold) and two large files, all random.
func writeOverlapTree(t *testing.T, root string) {
	t.Helper()
	write := func(rel string, size int) {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		data := make([]byte, size)
		if _, err := rand.Read(data); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 300; i++ {
		write(fmt.Sprintf("small/d%02d/f%03d.dat", i%10, i), 8<<10)
	}
	write("large/a.bin", 4<<20)
	write("large/b.bin", 4<<20)
}

func overlapCopyArgs(state, src, dest string) []string {
	return []string{"copy",
		"--state-dir", state,
		"--progress", "never",
		"--verify", "sha256",
		"--large-threshold", "1MiB",
		"--jobs", "4", "--streams", "4",
		src, "user@fake-host:" + dest}
}

// TestProcessSSHOverlapCopy: over the ssh transport with real rsync and a
// real sftp-server, the small-file rsync batches and the large-file SFTP
// sessions are live at the same time, the run never holds more than
// --jobs × --streams transfer connections, and the tree arrives byte-exact.
func TestProcessSSHOverlapCopy(t *testing.T) {
	requireGNURemote(t)
	track := filepath.Join(t.TempDir(), "track.log")
	env := newRunEnv(t, "CATSYNC_SSHH_TRACK="+track, "CATSYNC_SSHH_RATE_KBPS=512")
	src := t.TempDir()
	dest := filepath.Join(t.TempDir(), "dest")
	writeOverlapTree(t, src)
	began := time.Now()
	code, stdout, stderr := env.run(t, overlapCopyArgs(env.state, src, dest)...)
	if code != 0 {
		t.Fatalf("copy exit=%d\nstdout=%s\nstderr=%s", code, stdout, stderr)
	}
	t.Logf("overlapped copy took %v", time.Since(began))
	requireTreeEqual(t, src, dest)
	if !strings.Contains(stdout, "at the same time") {
		t.Errorf("stdout does not report the overlap:\n%s", stdout)
	}
	peak, mixed := transferConcurrency(readSSHTrack(t, track))
	if !mixed {
		t.Error("no rsync connection was ever live next to an SFTP session")
	}
	if peak > 16 {
		t.Errorf("peak rsync + SFTP connections = %d, want at most 16 (--jobs 4 × --streams 4)", peak)
	}
}

// TestProcessSSHSequentialWhenBatchModeRejected: a configuration that would
// need a password (BatchMode is rejected) keeps the stages one after another,
// so no rsync connection ever runs next to an SFTP session.
func TestProcessSSHSequentialWhenBatchModeRejected(t *testing.T) {
	requireGNURemote(t)
	track := filepath.Join(t.TempDir(), "track.log")
	env := newRunEnv(t, "CATSYNC_SSHH_TRACK="+track, "CATSYNC_SSHH_REJECT_BATCH=1")
	src := t.TempDir()
	dest := filepath.Join(t.TempDir(), "dest")
	writeOverlapTree(t, src)
	code, stdout, stderr := env.run(t, overlapCopyArgs(env.state, src, dest)...)
	if code != 0 {
		t.Fatalf("copy exit=%d\nstdout=%s\nstderr=%s", code, stdout, stderr)
	}
	requireTreeEqual(t, src, dest)
	if !strings.Contains(stdout, "BatchMode probe failed") {
		t.Errorf("stdout does not explain the sequential order:\n%s", stdout)
	}
	if _, mixed := transferConcurrency(readSSHTrack(t, track)); mixed {
		t.Error("an rsync connection ran next to an SFTP session although ssh may prompt")
	}
}

// TestProcessSSHOverlapInterruptThenResume: SIGINT while rsync batches and
// SFTP sessions are both live leaves a resumable run, and resume completes
// the tree byte-exact.
func TestProcessSSHOverlapInterruptThenResume(t *testing.T) {
	requireGNURemote(t)
	track := filepath.Join(t.TempDir(), "track.log")
	env := newRunEnv(t, "CATSYNC_SSHH_TRACK="+track, "CATSYNC_SSHH_RATE_KBPS=256")
	src := t.TempDir()
	dest := filepath.Join(t.TempDir(), "dest")
	writeOverlapTree(t, src)

	cmd := exec.Command(catsyncBin, overlapCopyArgs(env.state, src, dest)...)
	cmd.Dir = env.home
	cmd.Env = env.env
	var out strings.Builder
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(60 * time.Second)
	for {
		if _, mixed := transferConcurrency(readSSHTrack(t, track)); mixed {
			break
		}
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			t.Fatalf("rsync and SFTP never ran together\n%s", out.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := cmd.Process.Signal(syscall.SIGINT); err != nil {
		t.Fatal(err)
	}
	err := cmd.Wait()
	if err == nil {
		t.Fatalf("copy finished despite the interruption\n%s", out.String())
	}
	if !strings.Contains(out.String(), "safe to resume") {
		t.Errorf("interrupted copy output does not report a resumable run:\n%s", out.String())
	}
	code, stdout, stderr := env.run(t, "resume", "--state-dir", env.state, "--progress", "never")
	if code != 0 {
		t.Fatalf("resume exit=%d\nstdout=%s\nstderr=%s", code, stdout, stderr)
	}
	requireTreeEqual(t, src, dest)
	// Nothing may be left behind: not a native temp (a file published and
	// recorded complete when the interruption came has its temp removed on
	// a bounded, non-prompting session, and resume's cleanup pass removes
	// any that remain; a temp that was being created when the interruption
	// came is removed before its transfer restarts), and not rsync's
	// partial directory (rsync removes it once it is empty).
	var leftovers []string
	err = filepath.Walk(dest, func(p string, fi os.FileInfo, err error) error {
		if err == nil && (strings.HasPrefix(fi.Name(), ".catsync-tmp-") || fi.Name() == rsync.DefaultPartialDir) {
			leftovers = append(leftovers, p)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(leftovers) > 0 {
		t.Errorf("left behind after the interruption and resume: %v", leftovers)
	}
}
