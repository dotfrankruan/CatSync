//go:build unix

package executor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/benchtiming"
	"github.com/dotfrankruan/CatSync/internal/state"
	"github.com/dotfrankruan/CatSync/internal/target"
	"github.com/dotfrankruan/CatSync/internal/testutil/mockexec"
)

func TestNativePoolSessions(t *testing.T) {
	cases := []struct{ files, jobs, streams, want int }{
		{0, 4, 4, 0},
		{1, 4, 32, 32},
		{3, 4, 4, 12},
		{10, 2, 8, 16},
		{100, 16, 16, 64}, // capped at MaxSFTPStreams
		{5, 0, 0, 1},
	}
	for _, c := range cases {
		if got := nativePoolSessions(c.files, c.jobs, c.streams); got != c.want {
			t.Errorf("nativePoolSessions(%d, %d, %d) = %d, want %d", c.files, c.jobs, c.streams, got, c.want)
		}
	}
}

func (h *harness) assertSrcEqualsRemote(names ...string) {
	h.t.Helper()
	for _, name := range names {
		want, err := os.ReadFile(filepath.Join(h.src, name))
		if err != nil {
			h.t.Fatal(err)
		}
		got, err := os.ReadFile(filepath.Join(h.remoteDir, name))
		if err != nil {
			h.t.Fatalf("%s not published: %v", name, err)
		}
		if !bytes.Equal(got, want) {
			h.t.Errorf("%s content mismatch", name)
		}
	}
}

// TestNativeLargeStageSharesSessionPool: every large file of the stage
// leases sessions from one shared pool, so the stage dials at most the pool
// size (min(files, jobs) × streams) — not files × streams plus a probe and a
// cleanup session per file as before — and the opt-in timing recorder sees
// the session and first-write events.
func TestNativeLargeStageSharesSessionPool(t *testing.T) {
	timing := filepath.Join(t.TempDir(), "timing.jsonl")
	t.Setenv(benchtiming.EnvVar, timing)
	h := newHarness(t)
	const files = 6
	var names []string
	for i := 0; i < files; i++ {
		name := fmt.Sprintf("big%d.bin", i)
		h.writeSrc(name, 256<<10)
		names = append(names, name)
	}
	h.writeScript("ssh", "match=if [ -d\nexit=42\n")
	cfg := h.configNative()
	cfg.Verify = state.VerifyNone
	cfg.Jobs, cfg.Streams = 2, 2
	run, err := Sync(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if run.Status != state.StatusCompleted {
		t.Fatalf("run = %s (%q)", run.Status, run.Error)
	}
	h.assertSrcEqualsRemote(names...)
	sessions := len(sftpSessionInvocations(h.invocations()))
	if pool := nativePoolSessions(files, 2, 2); sessions < 1 || sessions > pool {
		t.Errorf("sftp sessions = %d, want 1..%d (one shared pool; files×streams would be %d)", sessions, pool, files*2)
	}
	// Remote temps were cleaned up through pool sessions.
	entries, err := os.ReadDir(h.remoteDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".catsync-tmp-") {
			t.Errorf("remote temp left behind: %s", e.Name())
		}
	}
	data, err := os.ReadFile(timing)
	if err != nil {
		t.Fatalf("timing file: %v", err)
	}
	for _, want := range []string{
		`"event":"native_large_sftp_session_0_dial_start"`,
		`"event":"native_large_sftp_session_0_ready"`,
		`"event":"native_large_first_write"`,
		`"event":"native_large_first_chunk_written"`,
	} {
		if !bytes.Contains(data, []byte(want)) {
			t.Errorf("timing events lack %s:\n%s", want, data)
		}
	}
}

// TestNativeLargeDownloadSharesSessionPool is the download counterpart.
func TestNativeLargeDownloadSharesSessionPool(t *testing.T) {
	if !mockexec.SFTPServerAvailable() {
		t.Skip("real sftp-server is unavailable")
	}
	h := newHarness(t)
	var records strings.Builder
	const files = 4
	for i := 0; i < files; i++ {
		name := fmt.Sprintf("dl%d.bin", i)
		p := filepath.Join(h.remoteDir, name)
		if err := os.WriteFile(p, bytes.Repeat([]byte{byte('a' + i)}, 128<<10), 0o640); err != nil {
			t.Fatal(err)
		}
		mt := time.Unix(1_700_600_000+int64(i), 0)
		if err := os.Chtimes(p, mt, mt); err != nil {
			t.Fatal(err)
		}
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		records.WriteString(sourceManifestRecord(name, fi.Size(), fi.ModTime()))
	}
	manifest := h.writeManifest("remote-source", "D\x00"+records.String())
	h.writeScript("ssh", "match=if [ -d\nstdout_file="+manifest+"\n")
	h.writeScript("rsync", "exit=0")
	cfg := h.configNative()
	cfg.Direction = target.RemoteToLocal
	cfg.SourceDir = h.src
	cfg.Dest.Path = h.remoteDir
	cfg.Backend = state.BackendMSCP
	cfg.Verify = state.VerifyNone
	cfg.Jobs, cfg.Streams = 2, 2
	run, err := Sync(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if run.Status != state.StatusCompleted {
		t.Fatalf("run = %s (%q)", run.Status, run.Error)
	}
	for i := 0; i < files; i++ {
		name := fmt.Sprintf("dl%d.bin", i)
		got, err := os.ReadFile(filepath.Join(h.src, name))
		if err != nil || !bytes.Equal(got, bytes.Repeat([]byte{byte('a' + i)}, 128<<10)) {
			t.Errorf("%s content mismatch (%v)", name, err)
		}
	}
	if sessions := len(sftpSessionInvocations(h.invocations())); sessions < 1 || sessions > nativePoolSessions(files, 2, 2) {
		t.Errorf("sftp sessions = %d, want 1..%d", sessions, nativePoolSessions(files, 2, 2))
	}
}

// TestNativeLargeStageSessionDiesMidStage: the stage pool's only session
// dies mid-transfer and the server accepts no new session. Files using it
// fail exactly as with a private session (checkpoints kept, nothing
// published), files after it fail on the dial, and a resume without the
// fault completes every file byte-exact.
func TestNativeLargeStageSessionDiesMidStage(t *testing.T) {
	h := newHarness(t)
	names := []string{"a.bin", "b.bin", "c.bin"}
	for _, n := range names {
		h.writeSrc(n, 1<<20)
	}
	h.writeScript("ssh", "match=if [ -d\nexit=42\n")
	cfg := h.configNative()
	cfg.Verify = state.VerifyNone
	cfg.Jobs, cfg.Streams = 1, 2
	var stderr bytes.Buffer
	cfg.Stderr = &stderr
	cfg.Env = h.nativeEnv(mockexec.EnvSFTPFailFrom+"=2", mockexec.EnvSFTPDieAfter+"=262144")
	run, err := Sync(context.Background(), cfg)
	if err == nil {
		t.Fatal("Sync with a dying session = nil, want error")
	}
	if !strings.Contains(stderr.String(), "ended") {
		t.Errorf("stderr = %q, want the lost-session warning", stderr.String())
	}
	for _, task := range run.Tasks {
		if task.Status != state.StatusFailed {
			t.Errorf("%s = %s, want failed", task.Path, task.Status)
		}
		if _, err := os.Stat(filepath.Join(h.remoteDir, task.Path)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s published despite the failure: %v", task.Path, err)
		}
	}
	first := run.Tasks[0]
	if first.Checkpoint == "" {
		t.Fatal("the interrupted file lost its checkpoint")
	}
	if _, err := os.Stat(first.Checkpoint); err != nil {
		t.Fatalf("checkpoint must survive: %v", err)
	}

	run2, err := Resume(context.Background(), Config{
		StateDir: h.stateDir,
		Programs: cfg.Programs,
		Env:      h.nativeEnv(),
	}, run.ID)
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if run2.Status != state.StatusCompleted {
		t.Fatalf("resumed run = %s (%q)", run2.Status, run2.Error)
	}
	h.assertSrcEqualsRemote(names...)
}

// TestNativeLargeStageInterruptThenResume: cancelling the run while a file
// copies over the shared pool reaps every session and leaves resumable
// state; the resume completes byte-exact.
func TestNativeLargeStageInterruptThenResume(t *testing.T) {
	timing := filepath.Join(t.TempDir(), "timing.jsonl")
	t.Setenv(benchtiming.EnvVar, timing)
	h := newHarness(t)
	names := []string{"x.bin", "y.bin"}
	for _, n := range names {
		h.writeSrc(n, 24<<20)
	}
	h.writeScript("ssh", "match=if [ -d\nexit=42\n")
	cfg := h.configNative()
	cfg.Verify = state.VerifyNone
	cfg.Jobs, cfg.Streams = 1, 2
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		// Interrupt as soon as data flows.
		for ctx.Err() == nil {
			if data, err := os.ReadFile(timing); err == nil && bytes.Contains(data, []byte("first_write")) {
				cancel()
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	run, err := Sync(ctx, cfg)
	if err == nil {
		t.Skip("the copy finished before the interrupt landed; nothing to resume")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Sync = %v, want context.Canceled", err)
	}
	if run.Status == state.StatusCompleted {
		t.Fatal("interrupted run recorded as completed")
	}
	run2, err := Resume(context.Background(), Config{
		StateDir: h.stateDir,
		Programs: cfg.Programs,
		Env:      h.nativeEnv(),
	}, run.ID)
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if run2.Status != state.StatusCompleted {
		t.Fatalf("resumed run = %s (%q)", run2.Status, run2.Error)
	}
	h.assertSrcEqualsRemote(names...)
}
