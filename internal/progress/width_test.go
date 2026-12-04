package progress

import (
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

type syncBuf struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

var ansi = regexp.MustCompile("\x1b\\[[0-9]*[A-Za-z]")

// TestTerminalLinesFitWidth: on a narrow terminal no drawn line is wider
// than the terminal, so a redraw never wraps and leaves rows behind.
func TestTerminalLinesFitWidth(t *testing.T) {
	const cols = 60
	var buf syncBuf
	r := NewWithWidth(&buf, 1<<30, 0, true, func() int { return cols })
	r.FilesTotal(3)
	r.FileStart("some/rather/long/directory/name/with/a/very-long-file-name-😼-日本語.iso", 1<<29, 0)
	r.Add(1 << 20)
	r.Phase("parallel-rsync+native-large")
	r.Finish(true)
	for _, raw := range strings.Split(buf.String(), "\n") {
		for _, seg := range strings.Split(ansi.ReplaceAllString(raw, ""), "\r") {
			w := 0
			for _, ch := range seg {
				w += cellWidth(ch)
			}
			if w > cols-1 {
				t.Errorf("drawn line is %d columns on a %d-column terminal: %q", w, cols, seg)
			}
		}
	}
}

func TestTruncateCells(t *testing.T) {
	for _, tc := range []struct {
		in   string
		max  int
		want string
	}{
		{"short", 10, "short"},
		{"exactly10!", 10, "exactly10!"},
		{"abcdefghijk", 10, "abcdefghi…"},
		{"日本語日本語", 7, "日本語…"},
		{"a😼b", 3, "a…"},
	} {
		if got := truncateCells(tc.in, tc.max); got != tc.want {
			t.Errorf("truncateCells(%q, %d) = %q, want %q", tc.in, tc.max, got, tc.want)
		}
	}
}

// TestFinalSpeedIsRunAverage: the final line reports the run's average
// rate. Bytes a backend never reported one by one (the jump to 100% on
// success) used to be divided by the milliseconds since the last tick.
func TestFinalSpeedIsRunAverage(t *testing.T) {
	var buf syncBuf
	r := NewWithBaseline(&buf, 100<<30, 0, false)
	r.Add(10 << 20)
	time.Sleep(200 * time.Millisecond)
	r.Finish(true)
	r.mu.Lock()
	snap := r.snapshotLocked(time.Now())
	r.mu.Unlock()
	if !snap.Final {
		t.Fatal("final snapshot not marked final")
	}
	// 10 MiB over at least 200 ms: at most 50 MiB/s. The old code showed
	// ~100 GiB divided by a few milliseconds.
	if snap.Speed > 60<<20 {
		t.Errorf("final speed %s/s, want the run average (<= 50 MiB/s)", bytes(uint64(snap.Speed)))
	}
	out := buf.String()
	last := out[strings.LastIndex(strings.TrimRight(out, "\n"), "\n")+1:]
	if !strings.Contains(out, "Average Speed") {
		t.Errorf("final output lacks \"Average Speed\":\n%s", last)
	}
}
