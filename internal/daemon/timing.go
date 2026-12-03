package daemon

import (
	"io"
	"os"
	"time"

	"github.com/dotfrankruan/CatSync/internal/benchtiming"
)

// timingRecorder is an opt-in, benchmark-only diagnostic. Setting
// CATSYNC_BENCH_TIMING to a path appends one JSON event per bootstrap phase.
// It carries no identities, paths, or payload data and is disabled by
// default. The SFTP session pools write their events to the same file from
// other goroutines; every line goes through benchtiming.AppendLine (one
// write call per line, under one process-wide mutex, on an O_APPEND
// descriptor), so lines from both never interleave.
type timingRecorder struct {
	file *os.File  // nil when w is not a file (tests)
	w    io.Writer // where lines go; file when it is set
}

// timingEvent is one JSONL record. The schema is additive: phase events
// carry only event/unix_nano/elapsed_ms, and the per-dial fields below are
// omitted from them, so existing parsers (scripts/benchmarks, the handoff
// acceptance script) read old and new files alike.
type timingEvent struct {
	Event     string `json:"event"`
	UnixNano  int64  `json:"unix_nano"`
	ElapsedMS int64  `json:"elapsed_ms,omitempty"`

	// data_dial fields.
	Transport  string `json:"transport,omitempty"`   // "tcp" or "quic"
	Channel    string `json:"channel,omitempty"`     // "http", "sftp", "exec", or "quic" (the QUIC connection)
	DurationUS *int64 `json:"duration_us,omitempty"` // dial + handshake (TCP) or stream open (QUIC)
	Resumed    *bool  `json:"resumed,omitempty"`     // TLS 1.3 PSK resumption; always false for QUIC
	Error      string `json:"error,omitempty"`       // protocol error code when the dial failed
	Reason     string `json:"reason,omitempty"`      // failure class, see the dialReason constants
}

// Data-dial timing event name and channel labels.
const (
	timingDataDial = "data_dial"

	dialChannelHTTP = "http"
	dialChannelSFTP = "sftp"
	dialChannelExec = "exec"
	dialChannelQUIC = "quic"
)

func newTimingRecorder() *timingRecorder {
	f := benchtiming.OpenFile()
	if f == nil {
		return nil
	}
	return &timingRecorder{file: f, w: f}
}

func (r *timingRecorder) event(name string) {
	if r == nil {
		return
	}
	_ = benchtiming.AppendLine(r.w, timingEvent{Event: name, UnixNano: time.Now().UnixNano(), ElapsedMS: benchtiming.Elapsed().Milliseconds()})
}

// dataDial records one data connection (TCP) or data stream (QUIC) setup:
// its transport, channel, duration, and whether TLS resumed. err, when not
// nil, is reduced to its protocol error code and failure reason (for
// example peer_closed, cancelled, or pin_mismatch); no addresses or
// messages are written.
func (r *timingRecorder) dataDial(transport, channel string, d time.Duration, resumed bool, err error) {
	if r == nil {
		return
	}
	us := d.Microseconds()
	ev := timingEvent{
		Event: timingDataDial, UnixNano: time.Now().UnixNano(), ElapsedMS: benchtiming.Elapsed().Milliseconds(),
		Transport: transport, Channel: channel, DurationUS: &us, Resumed: &resumed,
	}
	if err != nil {
		ev.Error, ev.Reason = dialFailureClass(err)
	}
	_ = benchtiming.AppendLine(r.w, ev)
}
