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
	"sync"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/backend/multistream"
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

// syncBuffer is a bytes.Buffer safe for the executor's concurrent writers.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// poolDegradationWarnings are the stage-pool warnings of sessionpool.go;
// "already closed" is the text of the errors an interrupt causes.
var poolDegradationWarnings = []string{
	"could not use SFTP session",
	"could not add SFTP session",
	"it will not be reused",
	"closing SFTP sessions",
	"already closed",
}

// TestNativeLargeInterruptWhileRampingIsQuiet: interrupting a multi-file,
// multi-stream native stage while its shared pool is still ramping prints
// no pool warning (before the fix, files that stopped first handed their
// closed sessions to files still copying, and each failed late join was
// printed as "a file could not use SFTP session N ... file already
// closed"; Close's teardown errors as "closing SFTP sessions"). The run is
// interrupted and resumable, and the resume is byte-exact.
func TestNativeLargeInterruptWhileRampingIsQuiet(t *testing.T) {
	h := newHarness(t)
	var names []string
	for i := 0; i < 8; i++ {
		name := fmt.Sprintf("big%d.bin", i)
		h.writeSrc(name, 40<<20) // three 16 MiB chunks
		names = append(names, name)
	}
	h.writeScript("ssh", "match=if [ -d\nexit=42\n")
	cfg := h.configNative()
	cfg.Verify = state.VerifyNone
	cfg.Jobs, cfg.Streams = 4, 4
	pool := nativePoolSessions(len(names), cfg.Jobs, cfg.Streams)
	// Hold every SFTP login from the (pool/2+3)-th on until it is aborted,
	// so the pool can never finish ramping: on a fast runner a fixed dial
	// delay let all sessions come up before the first chunk was durable.
	// The +3 leaves room for SFTP invocations that are not pool sessions.
	cfg.Env = h.nativeEnv(mockexec.EnvSFTPDialDelayMS+"=60",
		fmt.Sprintf("%s=%d", mockexec.EnvSFTPHoldFrom, pool/2+3))
	stderr := &syncBuffer{}
	cfg.Stderr = stderr
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var (
		mu                   sync.Mutex
		durable              bool
		ready, readyAtCancel int
		cancelled            bool
	)
	hook := func(stage string, ev multistream.SessionEvent) {
		mu.Lock()
		defer mu.Unlock()
		switch ev.Kind {
		case multistream.EventFirstChunkWritten:
			durable = true
		case multistream.EventSessionReady:
			ready++
		}
		// Interrupt once data is durable and half the pool is up.
		if !cancelled && durable && ready >= pool/2 {
			cancelled, readyAtCancel = true, ready
			cancel()
		}
	}
	run, err := syncWith(ctx, cfg, func(e *Executor) { e.sessionEventHook = hook })
	if err == nil {
		t.Fatal("the run finished before the interrupt; the test did not interrupt anything")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Sync = %v, want context.Canceled", err)
	}
	if run.Status == state.StatusCompleted {
		t.Fatal("interrupted run recorded as completed")
	}
	mu.Lock()
	if readyAtCancel >= pool {
		t.Errorf("all %d sessions were up at the interrupt; want it while the pool ramps", pool)
	}
	mu.Unlock()
	out := stderr.String()
	if !strings.Contains(out, "interrupted; run "+run.ID+" is safe to resume") {
		t.Errorf("stderr lacks the interrupt notice:\n%s", out)
	}
	for _, w := range poolDegradationWarnings {
		if strings.Contains(out, w) {
			t.Errorf("interrupt printed a pool warning (%q):\n%s", w, out)
		}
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

// TestStagePoolWarnsOnRealDegradation pins the stage pool's warnings for
// real (not interrupt-caused) degradation, which the pool still reports: a
// late handle that could not open (a dead session or a changed temp), a
// lost session, and a failed ramp dial.
func TestStagePoolWarnsOnRealDegradation(t *testing.T) {
	var stderr bytes.Buffer
	e := &Executor{stderr: &stderr}
	sp := &stagePool{stage: "native-large"}
	on := sp.onEvent(e)
	on(multistream.SessionEvent{Kind: multistream.EventHandleJoinFailed, Session: 3,
		Err: fmt.Errorf("multistream: session 3: stat temp: %w", multistream.ErrRemoteTempMismatch)})
	on(multistream.SessionEvent{Kind: multistream.EventSessionLost, Session: 1, Err: errors.New("session ended")})
	on(multistream.SessionEvent{Kind: multistream.EventDialFailed, Session: 5, Ramp: true, Background: true, Err: errors.New("no more sessions")})
	out := stderr.String()
	for _, want := range []string{
		"catsync: native-large: a file could not use SFTP session 3 (multistream: session 3: stat temp: " + multistream.ErrRemoteTempMismatch.Error() + "); it continues on its other sessions",
		"catsync: native-large: SFTP session 1 ended (session ended); it will not be reused",
		"catsync: native-large: could not add SFTP session 5 (no more sessions); continuing with fewer sessions",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("stderr lacks %q:\n%s", want, out)
		}
	}
}
