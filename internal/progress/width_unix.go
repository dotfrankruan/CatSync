//go:build unix

package progress

import (
	"io"
	"os"

	"golang.org/x/sys/unix"
)

// TerminalWidth returns a func that reads w's terminal width in columns at
// each call, falling back to $COLUMNS, or 0 when neither is known.
func TerminalWidth(w io.Writer) func() int {
	f, ok := w.(*os.File)
	return func() int {
		if ok {
			if ws, err := unix.IoctlGetWinsize(int(f.Fd()), unix.TIOCGWINSZ); err == nil && ws.Col > 0 {
				return int(ws.Col)
			}
		}
		return columnsFromEnv()
	}
}
