//go:build unix

package daemon

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/benchtiming"
)

func TestNewTimingRecorderTightensExistingFileMode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "timing.jsonl")
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CATSYNC_BENCH_TIMING", path)
	r := newTimingRecorder()
	if r == nil {
		t.Fatal("recorder is nil")
	}
	defer r.file.Close()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("mode = %o, want 600", got)
	}
}

// TestTimingRecordersShareFileWithoutInterleaving: the daemon client's
// recorder and the SFTP session pools' benchtiming recorders append to the
// same CATSYNC_BENCH_TIMING file from concurrent goroutines of one process.
// Every line must stay one intact JSON object.
func TestTimingRecordersShareFileWithoutInterleaving(t *testing.T) {
	path := filepath.Join(t.TempDir(), "timing.jsonl")
	t.Setenv("CATSYNC_BENCH_TIMING", path)
	const writers, perWriter = 8, 400
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		daemonRec := newTimingRecorder()
		poolRec := benchtiming.Open()
		if daemonRec == nil || poolRec == nil {
			t.Fatal("recorder is nil")
		}
		t.Cleanup(func() { _ = daemonRec.file.Close(); _ = poolRec.Close() })
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				daemonRec.dataDial("tcp", dialChannelSFTP, time.Duration(i)*time.Microsecond, i%2 == 0, nil)
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				poolRec.Record("sftp_session_ready", i, time.Duration(i)*time.Microsecond)
			}
		}()
	}
	wg.Wait()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	if len(lines) != 2*writers*perWriter {
		t.Fatalf("lines = %d, want %d", len(lines), 2*writers*perWriter)
	}
	var dials, pool int
	for i, line := range lines {
		var ev map[string]any
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("line %d is not one JSON object (%v): %q", i, err, line)
		}
		switch ev["event"] {
		case timingDataDial:
			dials++
		case "sftp_session_ready":
			pool++
		default:
			t.Fatalf("line %d has event %v", i, ev["event"])
		}
	}
	if dials != writers*perWriter || pool != writers*perWriter {
		t.Errorf("data_dial = %d, pool = %d, want %d each", dials, pool, writers*perWriter)
	}
}
