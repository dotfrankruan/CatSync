//go:build !unix

package progress

import "io"

// TerminalWidth returns a func reporting $COLUMNS, or 0 when it is unset.
func TerminalWidth(io.Writer) func() int {
	return columnsFromEnv
}
