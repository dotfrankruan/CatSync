// Package benchtiming is an opt-in, benchmark-only event recorder. Setting
// CATSYNC_BENCH_TIMING to a path appends one JSON object per event to that
// file, in the same line format the daemon bootstrap recorder writes
// ({"event", "unix_nano", "elapsed_ms"}), so scripts/benchmarks/run.py reads
// both. Events carry no identities, paths, or payload data. When the
// variable is unset, Open returns nil and every method is a no-op.
package benchtiming

import (
	"encoding/json"
	"os"
	"sync"
	"time"
)

// EnvVar names the output path variable.
const EnvVar = "CATSYNC_BENCH_TIMING"

var processStart = time.Now()

// Recorder appends events to one file. A nil *Recorder is valid and
// records nothing.
type Recorder struct {
	mu   sync.Mutex
	file *os.File
	enc  *json.Encoder
}

// Event is one recorded line. Session and SinceMS are optional details for
// SFTP session events.
type Event struct {
	Event     string   `json:"event"`
	UnixNano  int64    `json:"unix_nano"`
	ElapsedMS int64    `json:"elapsed_ms,omitempty"`
	Session   *int     `json:"session,omitempty"`
	SinceMS   *float64 `json:"since_ms,omitempty"`
}

// Open returns a recorder for CATSYNC_BENCH_TIMING, or nil when it is unset
// or cannot be opened (timing is diagnostic and never fails a run).
func Open() *Recorder {
	path := os.Getenv(EnvVar)
	if path == "" {
		return nil
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil
	}
	// O_CREATE honors the mode only for new files; tighten pre-existing ones.
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return nil
	}
	return &Recorder{file: f, enc: json.NewEncoder(f)}
}

// Record appends one event. session < 0 omits the session field; since is
// the event's own reference duration (for example time since the pool was
// created) and is omitted when negative.
func (r *Recorder) Record(name string, session int, since time.Duration) {
	if r == nil {
		return
	}
	ev := Event{Event: name, UnixNano: time.Now().UnixNano(), ElapsedMS: time.Since(processStart).Milliseconds()}
	if session >= 0 {
		ev.Session = &session
	}
	if since >= 0 {
		ms := float64(since.Microseconds()) / 1000
		ev.SinceMS = &ms
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	_ = r.enc.Encode(ev)
}

// Close closes the output file.
func (r *Recorder) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.file.Close()
}
