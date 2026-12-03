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

// sftpDataSessions counts the mock SFTP sessions that carried at least one
// READ or WRITE request (recorded under mockexec.EnvSFTPHoldData).
func (h *harness) sftpDataSessions() int {
	h.t.Helper()
	data, err := os.ReadFile(filepath.Join(h.stateDir, "record", mockexec.SFTPDataLog))
	if err != nil {
		h.t.Fatalf("sftp data log: %v", err)
	}
	n := 0
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var reads, writes int
		if _, err := fmt.Sscanf(line, "%d %d", &reads, &writes); err == nil && reads+writes > 0 {
			n++
		}
	}
	return n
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
// leases sessions from one shared pool, so the stage dials exactly the pool
// size (min(files, jobs) × streams; the BatchMode check is one of them) —
// not files × streams plus a probe and a cleanup session per file as
// before — every pool session carries data, and the opt-in timing recorder
// sees the session and first-write events. The mock server holds writes
// until the first two files have opened their 4 handles, so the ramp
// always completes first and the counts are exact.
func TestNativeLargeStageSharesSessionPool(t *testing.T) {
	timing := filepath.Join(t.TempDir(), "timing.jsonl")
	t.Setenv(benchtiming.EnvVar, timing)
	h := newHarness(t)
	const files = 6
	var names []string
	for i := 0; i < files; i++ {
		name := fmt.Sprintf("big%d.bin", i)
		h.writeSrc(name, 512<<10) // two copy-buffer writes: one per session
		names = append(names, name)
	}
	h.writeScript("ssh", "match=if [ -d\nexit=42\n")
	cfg := h.configNative()
	cfg.Verify = state.VerifyNone
	cfg.Jobs, cfg.Streams = 2, 2
	cfg.Env = h.nativeEnv(mockexec.EnvSFTPHoldData + "=4")
	run, err := Sync(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if run.Status != state.StatusCompleted {
		t.Fatalf("run = %s (%q)", run.Status, run.Error)
	}
	h.assertSrcEqualsRemote(names...)
	sessions := len(sftpSessionInvocations(h.invocations()))
	if pool := nativePoolSessions(files, 2, 2); sessions != pool {
		t.Errorf("sftp sessions = %d, want %d (one shared pool; files×streams would be %d)", sessions, pool, files*2)
	}
	if used := h.sftpDataSessions(); used != 4 {
		t.Errorf("sessions that carried data = %d, want all 4", used)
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
		if err := os.WriteFile(p, bytes.Repeat([]byte{byte('a' + i)}, 512<<10), 0o640); err != nil {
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
	cfg.Env = h.nativeEnv(mockexec.EnvSFTPHoldData + "=4")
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
		if err != nil || !bytes.Equal(got, bytes.Repeat([]byte{byte('a' + i)}, 512<<10)) {
			t.Errorf("%s content mismatch (%v)", name, err)
		}
	}
	if sessions := len(sftpSessionInvocations(h.invocations())); sessions != nativePoolSessions(files, 2, 2) {
		t.Errorf("sftp sessions = %d, want %d", sessions, nativePoolSessions(files, 2, 2))
	}
	if used := h.sftpDataSessions(); used != 4 {
		t.Errorf("sessions that carried data = %d, want all 4", used)
	}
}

// TestNativeEagerNoHardlinkDialsOnce is the password-user path on a server
// without hardlink support: the BatchMode check would be rejected, but
// routing needs only the pool's first session, so exactly one interactive
// SFTP login happens (one prompt, as before the shared pool) before the
// files go to rsync.
func TestNativeEagerNoHardlinkDialsOnce(t *testing.T) {
	h := newHarness(t)
	var records []string
	for _, name := range []string{"a.bin", "b.bin"} {
		h.writeSrc(name, 2048)
		records = append(records, h.newFileRecord(name))
	}
	post := h.writeManifest("post", manifestContent(records...))
	h.scriptSSHFreshDest(post)
	h.writeScript("rsync", "exit=0")
	cfg := h.configNative()
	cfg.Verify = state.VerifyNone
	cfg.Jobs, cfg.Streams = 2, 4
	cfg.Env = h.nativeEnv(mockexec.EnvSFTPNoExt+"=1", mockexec.EnvSFTPRejectBatch+"=1")
	run, err := Sync(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if run.Status != state.StatusCompleted {
		t.Fatalf("run = %s (%q), want completed via rsync", run.Status, run.Error)
	}
	for _, task := range run.Tasks {
		if task.Backend != state.BackendRsync {
			t.Errorf("%s backend = %s, want rerouted to rsync", task.Path, task.Backend)
		}
	}
	sessions := sftpSessionInvocations(h.invocations())
	if len(sessions) != 1 {
		t.Fatalf("sftp sessions = %d, want exactly 1 (the interactive routing session)", len(sessions))
	}
	if hasBatchMode(sessions[0].Args) {
		t.Errorf("routing session argv = %q, want the user's interactive ssh", sessions[0].Args)
	}
}

// TestNativeEagerRampDialsBeforeFiles: when the BatchMode check is
// rejected (password user), the stage says so and dials every pool session
// in the foreground before the first file writes, so no prompt can appear
// once file progress is drawn.
func TestNativeEagerRampDialsBeforeFiles(t *testing.T) {
	timing := filepath.Join(t.TempDir(), "timing.jsonl")
	t.Setenv(benchtiming.EnvVar, timing)
	h := newHarness(t)
	names := []string{"a.bin", "b.bin"}
	for _, n := range names {
		h.writeSrc(n, 512<<10)
	}
	h.writeScript("ssh", "match=if [ -d\nexit=42\n")
	cfg := h.configNative()
	cfg.Verify = state.VerifyNone
	cfg.Jobs, cfg.Streams = 2, 2
	cfg.Env = h.nativeEnv(mockexec.EnvSFTPRejectBatch + "=1")
	var stderr bytes.Buffer
	cfg.Stderr = &stderr
	run, err := Sync(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if run.Status != state.StatusCompleted {
		t.Fatalf("run = %s (%q)", run.Status, run.Error)
	}
	h.assertSrcEqualsRemote(names...)
	if !strings.Contains(stderr.String(), "opening the other 3 SFTP session(s) now, before any file starts") {
		t.Errorf("stderr = %q, want the eager-ramp note", stderr.String())
	}
	sessions := sftpSessionInvocations(h.invocations())
	if len(sessions) != 5 {
		t.Fatalf("sftp sessions = %d, want 5 (first, rejected BatchMode check, 3 eager)", len(sessions))
	}
	// Logged as each mock exits, so count: only the check used BatchMode.
	if batch := countBatchMode(sessions); batch != 1 {
		t.Errorf("BatchMode sftp sessions = %d, want only the rejected check", batch)
	}
	data, err := os.ReadFile(timing)
	if err != nil {
		t.Fatal(err)
	}
	firstWrite := bytes.Index(data, []byte("native_large_first_write"))
	lastReady := bytes.LastIndex(data, []byte("_ready"))
	if firstWrite < 0 || lastReady < 0 || lastReady > firstWrite {
		t.Errorf("a session became ready after the first file write:\n%s", data)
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
