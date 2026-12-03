// Package benchtiming is an opt-in, benchmark-only event recorder. Setting
// CATSYNC_BENCH_TIMING to a path appends one JSON object per event to that
// file, in the same line format the daemon bootstrap recorder writes
// ({"event", "unix_nano", "elapsed_ms"}), so scripts/benchmarks/run.py reads
// both. Events carry no identities, paths, or payload data. When the
// variable is unset, Open returns nil and every method is a no-op.
//
// Several writers share the file: every stage's session pool and the daemon
// client's bootstrap and data_dial events, from concurrent goroutines of one
// process. They all go through OpenFile and AppendLine, which keep each line
// intact: the file is opened with O_APPEND, so every write lands at the end
// of the file even across processes and descriptors, each line is one
// write call, and a process-wide mutex serializes those calls, so lines of
// one process never interleave even where the kernel does not make appends
// atomic.
package benchtiming

import (
	"encoding/json"
	"io"
	"os"
	"sync"
	"time"
)

// EnvVar names the output path variable.
const EnvVar = "CATSYNC_BENCH_TIMING"

var processStart = time.Now()

// writeMu serializes AppendLine across every writer of this process.
var writeMu sync.Mutex

// OpenFile opens the CATSYNC_BENCH_TIMING file for appending with mode
// 0600, or returns nil when the variable is unset or the file cannot be
// opened or made private (timing is diagnostic and never fails a run).
func OpenFile() *os.File {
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
	return f
}

// AppendLine writes v as one JSON line to w with a single Write call, under
// the process-wide timing mutex. With w opened by OpenFile, concurrent
// writers in this process and in others never split or interleave a line.
func AppendLine(w io.Writer, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	writeMu.Lock()
	defer writeMu.Unlock()
	_, err = w.Write(b)
	return err
}

// Elapsed is the time since this process started, the elapsed_ms clock
// every timing line uses.
func Elapsed() time.Duration { return time.Since(processStart) }

// Recorder appends events to one file. A nil *Recorder is valid and
// records nothing.
type Recorder struct {
	mu   sync.Mutex
	file *os.File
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
	f := OpenFile()
	if f == nil {
		return nil
	}
	return &Recorder{file: f}
}

// Record appends one event. session < 0 omits the session field; since is
// the event's own reference duration (for example time since the pool was
// created) and is omitted when negative.
func (r *Recorder) Record(name string, session int, since time.Duration) {
	if r == nil {
		return
	}
	ev := Event{Event: name, UnixNano: time.Now().UnixNano(), ElapsedMS: Elapsed().Milliseconds()}
	if session >= 0 {
		ev.Session = &session
	}
	if since >= 0 {
		ms := float64(since.Microseconds()) / 1000
		ev.SinceMS = &ms
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	_ = AppendLine(r.file, ev)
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
