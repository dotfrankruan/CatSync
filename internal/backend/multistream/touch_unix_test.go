//go:build unix

package multistream

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dotfrankruan/CatSync/internal/process"
	"github.com/dotfrankruan/CatSync/internal/target"
)

// bsdTouchMessage is what BSD and macOS touch print for "-d @EPOCH".
const bsdTouchMessage = "touch: out of range or illegal time specification: YYYY-MM-DDThh:mm:SS[.frac][tz]"

// stubSSH writes an executable ssh stand-in that prints stderr and exits
// with code, as ssh does when the remote command fails that way.
func stubSSH(t *testing.T, stderr string, code string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "ssh")
	script := "#!/bin/sh\nprintf '%s\\n' '" + stderr + "' >&2\nexit " + code + "\n"
	if err := os.WriteFile(p, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

// TestSetRemoteMtimeNamesGNUTouch: a remote touch that rejects -d @EPOCH
// (BSD/macOS) yields an error that names the GNU coreutils requirement and
// the remote's own message, keeps the exit error reachable, and still
// forwards the remote stderr to the configured writer.
func TestSetRemoteMtimeNamesGNUTouch(t *testing.T) {
	var forwarded strings.Builder
	cfg := SFTPConfig{
		Program: stubSSH(t, "Welcome banner\n"+bsdTouchMessage, "1"),
		Dest:    target.Destination{Host: "example.com", Path: "/data"},
		Stderr:  &forwarded,
	}
	err := setRemoteMtime(context.Background(), cfg, "/data/.catsync-tmp-x", time.Unix(1700000000, 5))
	if err == nil {
		t.Fatal("setRemoteMtime succeeded against a BSD-style touch")
	}
	msg := err.Error()
	for _, want := range []string{"GNU coreutils touch", "touch -m -d @EPOCH", bsdTouchMessage, "catsync resume"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error %q does not mention %q", msg, want)
		}
	}
	if strings.Contains(msg, "Welcome banner") {
		t.Errorf("error %q quotes the banner instead of touch's own message", msg)
	}
	var exitErr *process.ExitError
	if !errors.As(err, &exitErr) || exitErr.Code != 1 {
		t.Errorf("error %v does not wrap the exit status 1", err)
	}
	if !strings.Contains(forwarded.String(), bsdTouchMessage) {
		t.Errorf("remote stderr was not forwarded: %q", forwarded.String())
	}
}

// TestSetRemoteMtimeSSHFailureHasNoTouchHint: ssh's own failure (exit 255)
// means touch may never have run, so the error does not blame touch.
func TestSetRemoteMtimeSSHFailureHasNoTouchHint(t *testing.T) {
	cfg := SFTPConfig{
		Program: stubSSH(t, "ssh: connect to host example.com port 22: Connection refused", "255"),
		Dest:    target.Destination{Host: "example.com", Path: "/data"},
	}
	err := setRemoteMtime(context.Background(), cfg, "/data/.catsync-tmp-x", time.Unix(1700000000, 5))
	if err == nil {
		t.Fatal("setRemoteMtime succeeded although ssh failed")
	}
	if strings.Contains(err.Error(), "GNU") {
		t.Errorf("ssh failure %q is blamed on touch", err)
	}
	var exitErr *process.ExitError
	if !errors.As(err, &exitErr) || exitErr.Code != 255 {
		t.Errorf("error %v does not wrap the exit status 255", err)
	}
}

func TestLastLine(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"", ""},
		{"one\n", "one"},
		{"banner\n\ntouch: bad\n\n", "touch: bad"},
		{strings.Repeat("x", 300), strings.Repeat("x", 200) + "..."},
	} {
		if got := lastLine(tc.in); got != tc.want {
			t.Errorf("lastLine(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}
