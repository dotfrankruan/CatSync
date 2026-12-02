//go:build unix

package daemon

import (
	"os"
	"path/filepath"
	"testing"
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
