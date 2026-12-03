//go:build unix

package e2e

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// bsdTouchStub behaves like BSD/macOS touch for the one form CatSync uses:
// "-d @EPOCH" is rejected with BSD's message; everything else runs the
// host's touch.
const bsdTouchStub = `#!/bin/sh
prev=
for a in "$@"; do
  if [ "$prev" = "-d" ]; then case "$a" in @*) echo "touch: out of range or illegal time specification: YYYY-MM-DDThh:mm:SS[.frac][tz]" >&2; exit 1;; esac; fi
  prev=$a
done
exec ` + "%TOUCH%" + ` "$@"
`

// TestProcessSSHNonGNUTouchFailsClosed: over the ssh transport, a remote
// touch without GNU's "-d @EPOCH" fails the native upload before publish.
// The final path never appears with a wrong mtime, the task error names GNU
// touch, a resume against the same remote fails the same way, and a resume
// once GNU touch is available publishes the file with its exact mtime.
func TestProcessSSHNonGNUTouchFailsClosed(t *testing.T) {
	requireGNURemote(t)
	hostTouch, err := exec.LookPath("touch")
	if err != nil {
		t.Skip("touch is not installed")
	}
	stubDir := t.TempDir()
	stub := strings.Replace(bsdTouchStub, "%TOUCH%", hostTouch, 1)
	if err := os.WriteFile(filepath.Join(stubDir, "touch"), []byte(stub), 0o755); err != nil {
		t.Fatal(err)
	}
	remotePath := stubDir
	if gnuRemoteDir != "" {
		// GNU find still comes from the shim; only touch is BSD-like.
		remotePath += string(os.PathListSeparator) + gnuRemoteDir
	}
	bsd := newRunEnv(t, "CATSYNC_SSHH_REMOTE_PATH="+remotePath)

	src := t.TempDir()
	data := bytes.Repeat([]byte("catsync"), 300_000) // ~2 MiB: native-large
	srcFile := filepath.Join(src, "big.bin")
	if err := os.WriteFile(srcFile, data, 0o644); err != nil {
		t.Fatal(err)
	}
	mtime := time.Unix(1700000000, 123456789)
	if err := os.Chtimes(srcFile, mtime, mtime); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "dest")
	final := filepath.Join(dest, "big.bin")

	code, stdout, stderr := bsd.run(t, "copy", "--state-dir", bsd.state, "--progress", "never",
		"--large-threshold", "1MiB", src, "user@fake-host:"+dest)
	if code == 0 {
		t.Fatalf("copy succeeded with a BSD-style remote touch\nstdout=%s\nstderr=%s", stdout, stderr)
	}
	if !strings.Contains(stderr, "illegal time specification") {
		t.Errorf("the remote touch message did not reach stderr:\n%s", stderr)
	}
	if _, err := os.Lstat(final); !os.IsNotExist(err) {
		t.Fatalf("final path exists after the failed mtime step (err=%v)", err)
	}
	temps, _ := filepath.Glob(filepath.Join(dest, ".catsync-tmp-big.bin-*"))
	if len(temps) != 1 {
		t.Fatalf("remote temps = %v, want exactly one kept for resume", temps)
	}
	if fi, err := os.Stat(temps[0]); err != nil || fi.Size() != int64(len(data)) {
		t.Fatalf("remote temp %s: %v, want all %d bytes kept", temps[0], err, len(data))
	}

	_, status, _ := bsd.run(t, "status", "--verbose", "--state-dir", bsd.state)
	for _, want := range []string{"failed", "GNU coreutils touch", "illegal time specification"} {
		if !strings.Contains(status, want) {
			t.Errorf("status does not mention %q:\n%s", want, status)
		}
	}

	code, stdout, stderr = bsd.run(t, "resume", "--state-dir", bsd.state, "--progress", "never")
	if code == 0 {
		t.Fatalf("resume succeeded with a BSD-style remote touch\nstdout=%s\nstderr=%s", stdout, stderr)
	}
	if _, err := os.Lstat(final); !os.IsNotExist(err) {
		t.Fatalf("final path exists after the failed resume (err=%v)", err)
	}

	// The same state directory, now with the host's (GNU) touch remotely.
	gnu := newRunEnv(t)
	gnu.state = bsd.state
	code, stdout, stderr = gnu.run(t, "resume", "--state-dir", gnu.state, "--progress", "never")
	if code != 0 {
		t.Fatalf("resume with GNU touch exit=%d\nstdout=%s\nstderr=%s", code, stdout, stderr)
	}
	got, err := os.ReadFile(final)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Error("published content differs from the source")
	}
	fi, err := os.Stat(final)
	if err != nil {
		t.Fatal(err)
	}
	if !fi.ModTime().Equal(mtime) {
		t.Errorf("published mtime = %v, want %v", fi.ModTime(), mtime)
	}
	if left, _ := filepath.Glob(filepath.Join(dest, ".catsync-tmp-*")); len(left) != 0 {
		t.Errorf("remote temps left after completion: %v", left)
	}
}
