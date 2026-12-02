//go:build unix

package benchtiming

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDisabledRecorderIsNoOp(t *testing.T) {
	t.Setenv(EnvVar, "")
	r := Open()
	if r != nil {
		t.Fatal("recorder enabled without the variable")
	}
	r.Record("x", 1, time.Second) // must not panic
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestRecorderWritesPrivateJSONLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "timing.jsonl")
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv(EnvVar, path)
	r := Open()
	if r == nil {
		t.Fatal("recorder is nil")
	}
	r.Record("sftp_session_2_ready", 2, 1500*time.Microsecond)
	r.Record("first_write", -1, -1)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Errorf("mode = %o, want 600", got)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 2 {
		t.Fatalf("lines = %q", lines)
	}
	var ev Event
	if err := json.Unmarshal([]byte(lines[0]), &ev); err != nil {
		t.Fatal(err)
	}
	if ev.Event != "sftp_session_2_ready" || ev.UnixNano == 0 || ev.Session == nil || *ev.Session != 2 || ev.SinceMS == nil || *ev.SinceMS != 1.5 {
		t.Errorf("event = %+v", ev)
	}
	if strings.Contains(lines[1], "session") || strings.Contains(lines[1], "since_ms") {
		t.Errorf("optional fields not omitted: %s", lines[1])
	}
}
