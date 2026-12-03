//go:build unix

package cli

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestCLIInterruptDuringPlanningRecordsNoRun sends a real SIGINT while the
// destination manifest is collected. The command exits with the usual
// interrupted-transfer status (1), says no run was recorded, status shows
// no run, and the same command again transfers with the native backends
// instead of resuming an all-rsync conservative plan.
func TestCLIInterruptDuringPlanningRecordsNoRun(t *testing.T) {
	h := newCLIHarness(t)
	h.armNative()
	h.writeSrc("small.txt", 10)
	h.writeSrc("big.bin", 2048)
	ready := filepath.Join(t.TempDir(), "ready")
	h.writeScript("ssh", fmt.Sprintf("match=if [ -d\nready_file=%s\nsleep_ms=30000\n", ready))
	h.writeScript("rsync", "exit=0")

	args := []string{"copy", "--state-dir", h.stateDir, "--large-threshold", "1KiB", h.src, "user@host:" + h.remoteDir}
	type result struct {
		code   int
		stderr string
	}
	done := make(chan result, 1)
	go func() {
		code, _, stderr := run(t, args...)
		done <- result{code, stderr}
	}()
	deadline := time.Now().Add(30 * time.Second)
	for {
		if _, err := os.Stat(ready); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("manifest command never started")
		}
		time.Sleep(10 * time.Millisecond)
	}
	self, err := os.FindProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	if err := self.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	res := <-done
	if res.code != ExitError {
		t.Fatalf("interrupted copy exit = %d, want %d\n%s", res.code, ExitError, res.stderr)
	}
	if !strings.Contains(res.stderr, "planning interrupted; no run was recorded") {
		t.Errorf("stderr lacks the interruption report:\n%s", res.stderr)
	}
	for _, bad := range []string{"planning conservatively", "is recorded; inspect"} {
		if strings.Contains(res.stderr, bad) {
			t.Errorf("stderr contains %q:\n%s", bad, res.stderr)
		}
	}
	if code, stdout, _ := run(t, "status", "--state-dir", h.stateDir); code == ExitOK && strings.Contains(stdout, "run ") {
		t.Errorf("status after an interrupted plan shows a run:\n%s", stdout)
	}

	post := h.writeManifest("post", h.record("small.txt")+h.record("big.bin"))
	h.scriptFreshDestSSH(post)
	h.resetScriptCounters("ssh")
	code, stdout, stderr := run(t, args...)
	if code != ExitOK {
		t.Fatalf("rerun exit = %d, stderr:\n%s", code, stderr)
	}
	if strings.Contains(stdout+stderr, "resuming interrupted run") || strings.Contains(stderr, "planning conservatively") {
		t.Errorf("rerun resumed or planned conservatively:\n%s\n%s", stdout, stderr)
	}
	code, stdout, stderr = run(t, "status", "--state-dir", h.stateDir)
	if code != ExitOK {
		t.Fatalf("status exit = %d, stderr:\n%s", code, stderr)
	}
	if !strings.Contains(stdout, "native-small 1, native-small-sftp 0, native-large 1, rsync 0") {
		t.Errorf("rerun did not use the native plan:\n%s", stdout)
	}
}
