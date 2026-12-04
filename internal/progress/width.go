package progress

import (
	"os"
	"strconv"
	"strings"
)

// columnsFromEnv returns $COLUMNS when it is a positive number, else 0.
func columnsFromEnv() int {
	n, err := strconv.Atoi(strings.TrimSpace(os.Getenv("COLUMNS")))
	if err != nil || n <= 0 {
		return 0
	}
	return n
}

// cellWidth approximates how many terminal columns r occupies: 2 for East
// Asian wide characters and emoji, 0 for combining marks and zero-width
// joiners, 1 otherwise.
func cellWidth(r rune) int {
	switch {
	case r == 0x200D || (r >= 0x0300 && r <= 0x036F) || (r >= 0xFE00 && r <= 0xFE0F):
		return 0
	case (r >= 0x1100 && r <= 0x115F) || (r >= 0x2E80 && r <= 0xA4CF) ||
		(r >= 0xAC00 && r <= 0xD7A3) || (r >= 0xF900 && r <= 0xFAFF) ||
		(r >= 0xFE30 && r <= 0xFE4F) || (r >= 0xFF00 && r <= 0xFF60) ||
		(r >= 0xFFE0 && r <= 0xFFE6) || (r >= 0x1F300 && r <= 0x1FAFF) ||
		(r >= 0x20000 && r <= 0x3FFFD):
		return 2
	}
	return 1
}

// truncateCells cuts s so it occupies at most max columns, ending in "…"
// when anything was cut. It never splits a UTF-8 sequence.
func truncateCells(s string, max int) string {
	if max <= 0 {
		return ""
	}
	total := 0
	for _, r := range s {
		total += cellWidth(r)
	}
	if total <= max {
		return s
	}
	used := 0
	for i, r := range s {
		w := cellWidth(r)
		if used+w > max-1 { // keep one column for the ellipsis
			return s[:i] + "…"
		}
		used += w
	}
	return s
}
