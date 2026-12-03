//go:build unix

package e2e

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/state"
)

// slowRemoteTool installs a wrapper for a remote-side tool first on the
// harness's remote PATH. While the returned marker file exists the wrapper
// records its pid and hangs, so the run is deterministically inside the
// command that uses the tool; once the marker is removed it runs the real
// tool.
func slowRemoteTool(t *testing.T, tool string) (remotePath, pidFile, marker string) {
	t.Helper()
	real := ""
	if gnuRemoteDir != "" {
		if p := filepath.Join(gnuRemoteDir, tool); fileExists(p) {
			real = p
		}
	}
	if real == "" {
		p, err := exec.LookPath(tool)
		if err != nil {
			t.Skipf("%s is not installed", tool)
		}
		real = p
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	pidFile = filepath.Join(dir, tool+".pid")
	marker = filepath.Join(dir, "slow")
	if err := os.WriteFile(marker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	script := fmt.Sprintf("#!/bin/sh\nif [ -f '%s' ]; then echo $$ > '%s.tmp'; mv '%s.tmp' '%s'; exec sleep 120; fi\nexec '%s' \"$@\"\n",
		marker, pidFile, pidFile, pidFile, real)
	if err := os.WriteFile(filepath.Join(bin, tool), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	remotePath = bin
	if gnuRemoteDir != "" {
		remotePath += string(os.PathListSeparator) + gnuRemoteDir
	}
	return remotePath, pidFile, marker
}

// syncBuffer is a bytes.Buffer safe for a child's concurrent writes and
// the test's reads.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

func fileExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

// TestProcessSIGINTDuringVerificationThenResume: SIGINT that lands in the
// verification stage of a real catsync process (held there by a slow
// remote hash utility for sha256, or a slow remote find for the size
// check's destination manifest) stops the run promptly with the interrupt
// exit code, kills the remote command, records a resumable interrupted
// run, and resume redoes the verification and completes byte-exact.
func TestProcessSIGINTDuringVerificationThenResume(t *testing.T) {
	requireGNURemote(t)
	for _, tc := range []struct {
		verify, tool, inVerify, resumeLog string
	}{
		{"size", "find", "verify: size check of", "verify: size check of"},
		{"sha256", "sha256sum", "verify: SHA-256 content check of", "verify: SHA-256 content check of"},
	} {
		t.Run(tc.verify, func(t *testing.T) {
			remotePath, pidFile, marker := slowRemoteTool(t, tc.tool)
			env := newRunEnv(t, "CATSYNC_SSHH_REMOTE_PATH="+remotePath)
			src := t.TempDir()
			dest := filepath.Join(t.TempDir(), "dest")
			for i := 0; i < 60; i++ {
				p := filepath.Join(src, fmt.Sprintf("d%d", i%4), fmt.Sprintf("f%02d.dat", i))
				if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
					t.Fatal(err)
				}
				data := make([]byte, 1024+i*37)
				if _, err := rand.Read(data); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, data, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			cmd := exec.Command(catsyncBin, "copy", "--state-dir", env.state, "--progress", "never",
				"--verify", tc.verify, "--jobs", "4", "--streams", "2", src, "user@fake-host:"+dest)
			cmd.Dir = env.home
			cmd.Env = env.env
			var out syncBuffer
			cmd.Stdout, cmd.Stderr = &out, &out
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(90 * time.Second)
			for !fileExists(pidFile) {
				if time.Now().After(deadline) {
					_ = cmd.Process.Kill()
					t.Fatalf("the slow remote %s never ran\n%s", tc.tool, out.String())
				}
				time.Sleep(10 * time.Millisecond)
			}
			if !strings.Contains(out.String(), tc.inVerify) {
				_ = cmd.Process.Kill()
				t.Fatalf("the remote %s ran outside verification\n%s", tc.tool, out.String())
			}
			if err := cmd.Process.Signal(syscall.SIGINT); err != nil {
				t.Fatal(err)
			}
			signalled := time.Now()
			waited := make(chan error, 1)
			go func() { waited <- cmd.Wait() }()
			var err error
			select {
			case err = <-waited:
			case <-time.After(60 * time.Second):
				_ = cmd.Process.Kill()
				t.Fatalf("catsync ignored SIGINT during verification\n%s", out.String())
			}
			if took := time.Since(signalled); took > 15*time.Second {
				t.Errorf("catsync took %v to stop after SIGINT", took)
			}
			var ee *exec.ExitError
			if !errors.As(err, &ee) || ee.ExitCode() != 1 {
				t.Fatalf("interrupted copy: %v, want exit status 1\n%s", err, out.String())
			}
			if !strings.Contains(out.String(), "safe to resume") {
				t.Errorf("output does not report a resumable run:\n%s", out.String())
			}
			data, rerr := os.ReadFile(pidFile)
			if rerr != nil {
				t.Fatal(rerr)
			}
			pid, perr := strconv.Atoi(strings.TrimSpace(string(data)))
			if perr != nil {
				t.Fatal(perr)
			}
			if syscall.Kill(pid, 0) == nil {
				t.Errorf("remote %s (pid %d) survived the interrupt", tc.tool, pid)
			}
			store, serr := state.NewStore(env.state)
			if serr != nil {
				t.Fatal(serr)
			}
			run, lerr := store.Latest()
			if lerr != nil {
				t.Fatal(lerr)
			}
			if run.Status != state.StatusFailed || !strings.Contains(run.Error, "interrupted") || !run.Resumable() {
				t.Fatalf("recorded run = %s (%q), want interrupted and resumable", run.Status, run.Error)
			}
			for _, task := range run.Tasks {
				if task.Status != state.StatusPending {
					t.Errorf("task %s = %s (%q), want pending", task.Path, task.Status, task.Error)
				}
			}

			if err := os.Remove(marker); err != nil {
				t.Fatal(err)
			}
			code, stdout, stderr := env.run(t, "resume", "--state-dir", env.state, "--progress", "never")
			if code != 0 {
				t.Fatalf("resume exit=%d\nstdout=%s\nstderr=%s", code, stdout, stderr)
			}
			if !strings.Contains(stdout, tc.resumeLog) {
				t.Errorf("resume did not redo the verification:\n%s", stdout)
			}
			requireTreeEqual(t, src, dest)
			werr := filepath.Walk(dest, func(p string, fi os.FileInfo, err error) error {
				if err == nil && strings.HasPrefix(fi.Name(), ".catsync-") {
					t.Errorf("left behind after the interrupt and resume: %s", p)
				}
				return err
			})
			if werr != nil {
				t.Fatal(werr)
			}
			resumed, lerr := store.Load(run.ID)
			if lerr != nil {
				t.Fatal(lerr)
			}
			if resumed.Status != state.StatusCompleted {
				t.Errorf("resumed run = %s (%q)", resumed.Status, resumed.Error)
			}
		})
	}
}
