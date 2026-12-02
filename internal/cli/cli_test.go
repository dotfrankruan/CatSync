package cli

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
)

// run invokes Run and captures the exit code and both output streams.
func run(t *testing.T, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code = Run(args, &out, &errOut, "test-version")
	return code, out.String(), errOut.String()
}

// tempSource returns a validated-usable source directory.
func tempSource(t *testing.T) string {
	t.Helper()
	return t.TempDir()
}

func TestVersionCommand(t *testing.T) {
	for _, args := range [][]string{{"version"}, {"--version"}, {"-version"}} {
		code, stdout, stderr := run(t, args...)
		if code != ExitOK {
			t.Errorf("Run(%v) exit = %d, want %d (stderr %q)", args, code, ExitOK, stderr)
		}
		if got, want := stdout, "catsync test-version\n"; got != want {
			t.Errorf("Run(%v) stdout = %q, want %q", args, got, want)
		}
	}
}

func TestNoArgsPrintsUsage(t *testing.T) {
	code, _, stderr := run(t)
	if code != ExitUsage {
		t.Errorf("exit = %d, want %d", code, ExitUsage)
	}
	if !strings.Contains(stderr, "Usage: catsync") {
		t.Errorf("stderr missing usage text:\n%s", stderr)
	}
}

func TestUnknownCommand(t *testing.T) {
	code, _, stderr := run(t, "frobnicate")
	if code != ExitUsage {
		t.Errorf("exit = %d, want %d", code, ExitUsage)
	}
	if !strings.Contains(stderr, `unknown command "frobnicate"`) {
		t.Errorf("stderr missing unknown-command message:\n%s", stderr)
	}
}

func TestHelpCommand(t *testing.T) {
	code, stdout, _ := run(t, "help")
	if code != ExitOK {
		t.Errorf("exit = %d, want %d", code, ExitOK)
	}
	for _, cmd := range []string{"doctor", "plan", "copy", "sync", "resume", "status", "version"} {
		if !strings.Contains(stdout, cmd) {
			t.Errorf("usage text missing command %q:\n%s", cmd, stdout)
		}
	}
}

func TestDeleteIsRejectedExplicitly(t *testing.T) {
	src := tempSource(t)
	variants := [][]string{
		{"sync", "--delete", src, "user@host:/data"},
		{"sync", "-delete", src, "user@host:/data"},
		{"sync", "--delete=always", src, "user@host:/data"},
		{"sync", src, "user@host:/data", "--delete"},
		{"plan", "--delete", src, "host:/data"},
		{"resume", "--delete"},
	}
	for _, args := range variants {
		code, _, stderr := run(t, args...)
		if code != ExitUsage {
			t.Errorf("Run(%v) exit = %d, want %d", args, code, ExitUsage)
		}
		if !strings.Contains(stderr, "--delete is not a supported flag") ||
			!strings.Contains(stderr, "catsync sync") || !strings.Contains(stderr, "catsync copy") {
			t.Errorf("Run(%v) stderr missing explicit --delete rejection:\n%s", args, stderr)
		}
	}
}

func TestDeleteAfterDoubleDashIsPositional(t *testing.T) {
	src := tempSource(t)
	// "--" ends flag parsing; a trailing --delete becomes an operand and is
	// rejected by the operand-count check, not the deletion guard.
	code, _, _ := run(t, "sync", src, "host:/data", "--", "--delete")
	if code != ExitUsage {
		t.Errorf("exit = %d, want %d", code, ExitUsage)
	}
}

func TestResumeAndStatusWithEmptyStateDir(t *testing.T) {
	dir := t.TempDir()
	code, _, stderr := run(t, "resume", "--state-dir", dir)
	if code != ExitError {
		t.Errorf("resume exit = %d, want %d", code, ExitError)
	}
	if !strings.Contains(stderr, "no runs") {
		t.Errorf("resume stderr should report the empty state dir:\n%s", stderr)
	}
	code, _, stderr = run(t, "status", "--state-dir", dir)
	if code != ExitError {
		t.Errorf("status exit = %d, want %d", code, ExitError)
	}
	if !strings.Contains(stderr, "no runs") {
		t.Errorf("status stderr should report the empty state dir:\n%s", stderr)
	}
}

func TestStatusMissingRun(t *testing.T) {
	code, _, stderr := run(t, "status", "--state-dir", t.TempDir(), "no-such-run")
	if code != ExitError {
		t.Errorf("exit = %d, want %d", code, ExitError)
	}
	if !strings.Contains(stderr, "not found") {
		t.Errorf("stderr should report the missing run:\n%s", stderr)
	}
}

func TestVerificationDefaultsAndValidation(t *testing.T) {
	if got := defaultOptions().Verify; got != "auto" {
		t.Fatalf("default verify = %q, want auto", got)
	}
	for _, mode := range []string{"auto", "none", "size", "sha256"} {
		opts := defaultOptions()
		opts.Verify = mode
		if err := opts.Validate(); err != nil {
			t.Errorf("verify mode %q rejected: %v", mode, err)
		}
	}
}

func TestProgressDefaultsAndValidation(t *testing.T) {
	if got := defaultOptions().Progress; got != "auto" {
		t.Fatalf("default progress = %q, want auto", got)
	}
	for _, mode := range []string{"auto", "always", "never"} {
		opts := defaultOptions()
		opts.Progress = mode
		if err := opts.Validate(); err != nil {
			t.Errorf("progress mode %q rejected: %v", mode, err)
		}
	}
	opts := defaultOptions()
	opts.Progress = "sometimes"
	if err := opts.Validate(); err == nil || !strings.Contains(err.Error(), "--progress") {
		t.Fatalf("invalid progress = %v", err)
	}
}

func TestSSHMuxDefaultAndValidation(t *testing.T) {
	if got := defaultOptions().SSHMux; got != "auto" {
		t.Fatalf("default ssh-mux = %q, want auto", got)
	}
	for _, mode := range []string{"auto", "off"} {
		opts := defaultOptions()
		opts.SSHMux = mode
		if err := opts.Validate(); err != nil {
			t.Errorf("ssh-mux %q rejected: %v", mode, err)
		}
	}
	// resume takes the flag and validates it before touching any state.
	code, _, stderr := run(t, "resume", "--state-dir", t.TempDir(), "--ssh-mux", "on")
	if code != ExitUsage || !strings.Contains(stderr, "--ssh-mux") {
		t.Errorf("resume --ssh-mux on = exit %d, stderr %q; want a usage error", code, stderr)
	}
	// status does not take it: the setting is never recorded in run state.
	if code, _, _ := run(t, "status", "--state-dir", t.TempDir(), "--ssh-mux", "off"); code != ExitUsage {
		t.Errorf("status --ssh-mux exit = %d, want %d", code, ExitUsage)
	}
	var out, errb bytes.Buffer
	Run([]string{"copy", "-h"}, &out, &errb, "test")
	if help := errb.String(); !strings.Contains(help, "-ssh-mux") || !strings.Contains(help, "ControlMaster") {
		t.Errorf("copy --help does not document --ssh-mux:\n%s", help)
	}
}

func TestStateCommandsRejectExtraOperands(t *testing.T) {
	for _, name := range []string{"resume", "status"} {
		code, _, _ := run(t, name, "one", "two")
		if code != ExitUsage {
			t.Errorf("%s exit = %d, want %d", name, code, ExitUsage)
		}
	}
}

func TestTransferCommandsValidateSource(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist")
	code, _, stderr := run(t, "sync", missing, "user@host:/data")
	if code != ExitUsage {
		t.Errorf("exit = %d, want %d", code, ExitUsage)
	}
	if !strings.Contains(stderr, "source") {
		t.Errorf("stderr should describe the source problem:\n%s", stderr)
	}

	// A single regular file is a valid point-to-point source now, so an
	// unreadable source path is the remaining usage failure.
	unreadable := filepath.Join(t.TempDir(), "gone")
	code, _, stderr = run(t, "sync", unreadable, "user@host:/data")
	if code != ExitUsage {
		t.Errorf("exit = %d, want %d", code, ExitUsage)
	}
	if !strings.Contains(stderr, "source") {
		t.Errorf("stderr should describe the source problem:\n%s", stderr)
	}
}

func TestTransferCommandsValidateDestination(t *testing.T) {
	src := tempSource(t)
	cases := map[string]string{
		"local path, no host":  "/data/backup",
		"relative remote path": "user@host:data",
		"empty remote path":    "user@host:",
		"empty host":           "user@:/data",
	}
	for name, dest := range cases {
		t.Run(name, func(t *testing.T) {
			code, _, stderr := run(t, "sync", src, dest)
			if code != ExitUsage {
				t.Errorf("exit = %d, want %d", code, ExitUsage)
			}
			if !strings.Contains(stderr, "destination") {
				t.Errorf("stderr should describe the destination problem:\n%s", stderr)
			}
		})
	}
}

func TestTransferCommandsAcceptIPv6Destination(t *testing.T) {
	src := tempSource(t)
	// No network: the executor fails at the ssh tool check, proving the
	// bracketed IPv6 destination parsed and validated (no usage error).
	t.Setenv("CATSYNC_SSH", filepath.Join(t.TempDir(), "no-ssh"))
	code, _, _ := run(t, "sync", "--ipv6", src, "user@[2001:db8::1]:/data")
	if code != ExitError {
		t.Errorf("exit = %d, want %d", code, ExitError)
	}
}

func TestTransferCommandsRequireTwoOperands(t *testing.T) {
	src := tempSource(t)
	for _, args := range [][]string{
		{"sync"},
		{"sync", src},
		{"sync", src, "host:/data", "extra"},
	} {
		code, _, _ := run(t, args...)
		if code != ExitUsage {
			t.Errorf("Run(%v) exit = %d, want %d", args, code, ExitUsage)
		}
	}
}

func TestSharedOptionValidation(t *testing.T) {
	src := tempSource(t)
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"bad backend", []string{"--backend", "bogus"}, "--backend"},
		{"bad verify", []string{"--verify", "md5"}, "--verify"},
		{"quiet and verbose", []string{"--quiet", "--verbose"}, "cannot be used together"},
		{"zero jobs", []string{"--jobs", "0"}, "--jobs"},
		{"negative streams", []string{"--streams=-1"}, "--streams"},
		{"jobs above the sanity cap", []string{"--jobs", "65"}, "--jobs"},
		{"streams above the sanity cap", []string{"--streams", "65"}, "--streams"},
		{"bad threshold", []string{"--large-threshold", "ten"}, "invalid value"},
		{"empty state dir", []string{"--state-dir", ""}, "--state-dir"},
		{"bad ssh-mux", []string{"--ssh-mux", "yes"}, "--ssh-mux"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := append(append([]string{"sync"}, tc.args...), src, "host:/data")
			code, _, stderr := run(t, args...)
			if code != ExitUsage {
				t.Errorf("exit = %d, want %d (stderr %q)", code, ExitUsage, stderr)
			}
			if !strings.Contains(stderr, tc.want) {
				t.Errorf("stderr should mention %q:\n%s", tc.want, stderr)
			}
		})
	}
}

func TestSharedOptionsAccepted(t *testing.T) {
	src := tempSource(t)
	// Point ssh at a nonexistent program so the command fails fast at the
	// tool check without any network access; the point is that the option
	// set parses and validates (no usage error).
	t.Setenv("CATSYNC_SSH", filepath.Join(t.TempDir(), "no-ssh"))
	args := []string{
		"plan",
		"--backend", "rsync",
		"--dry-run",
		"--verbose",
		"--ipv6",
		"--state-dir", t.TempDir(),
		"--verify", "size",
		"--jobs", "8",
		"--streams", "2",
		"--large-threshold", "512MiB",
		"--ssh-mux", "off",
		src, "host:/data",
	}
	code, _, stderr := run(t, args...)
	if code != ExitError {
		t.Errorf("exit = %d, want %d (runtime tool failure)", code, ExitError)
	}
	if !strings.Contains(stderr, "ssh") {
		t.Errorf("stderr should blame ssh:\n%s", stderr)
	}
}

func TestUnknownFlagIsUsageError(t *testing.T) {
	src := tempSource(t)
	code, _, stderr := run(t, "sync", "--frobnicate", src, "host:/data")
	if code != ExitUsage {
		t.Errorf("exit = %d, want %d", code, ExitUsage)
	}
	if !strings.Contains(stderr, "flag provided but not defined") {
		t.Errorf("stderr should report the unknown flag:\n%s", stderr)
	}
}

func TestCommandHelpFlag(t *testing.T) {
	for _, name := range []string{"doctor", "plan", "sync", "resume", "status"} {
		code, _, stderr := run(t, name, "-h")
		if code != ExitOK {
			t.Errorf("%s -h exit = %d, want %d", name, code, ExitOK)
		}
		if !strings.Contains(stderr, "Usage: catsync "+name) {
			t.Errorf("%s -h should print command usage:\n%s", name, stderr)
		}
	}
}

func TestDefaultStateDirPrefersXDG(t *testing.T) {
	xdg := t.TempDir()
	t.Setenv("XDG_STATE_HOME", xdg)
	if got, want := defaultStateDir(), filepath.Join(xdg, "catsync"); got != want {
		t.Errorf("defaultStateDir() = %q, want %q", got, want)
	}
}

// TestInterspersedFlags verifies options work before, between, and after
// operands: a configuration error in a trailing flag proves the flag was
// parsed rather than swallowed as an operand.
func TestInterspersedFlags(t *testing.T) {
	src := tempSource(t)
	dest := "user@host:/data"
	cases := []struct {
		name string
		args []string
	}{
		{"flag after operands", []string{"plan", src, dest, "--backend", "bogus"}},
		{"flag before operands", []string{"plan", "--backend", "bogus", src, dest}},
		{"flag between operands", []string{"plan", src, "--backend", "bogus", dest}},
		{"equals form after operands", []string{"plan", src, dest, "--backend=bogus"}},
		{"single dash after operands", []string{"sync", src, dest, "-backend", "bogus"}},
		{"trailing invalid value", []string{"sync", src, dest, "--jobs", "0"}},
		{"trailing equals value", []string{"sync", src, dest, "--verify=md5"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, _, stderr := run(t, tc.args...)
			if code != ExitUsage {
				t.Fatalf("exit = %d, want %d as the trailing flag must be parsed (stderr %q)", code, ExitUsage, stderr)
			}
			if !strings.Contains(stderr, "catsync: plan:") && !strings.Contains(stderr, "catsync: sync:") {
				t.Errorf("stderr missing the command's configuration error:\n%s", stderr)
			}
		})
	}

	// The operand count is still enforced when flags trail the operands.
	code, _, stderr := run(t, "sync", src, "--jobs", "2")
	if code != ExitUsage || !strings.Contains(stderr, "got 1 operands") {
		t.Errorf("sync with one operand and trailing flag = %d (%q), want a usage error naming 1 operand", code, stderr)
	}

	// "--" ends option parsing: flag-like tokens after it are operands.
	code, _, stderr = run(t, "sync", src, dest, "--", "--jobs")
	if code != ExitUsage || !strings.Contains(stderr, "got 3 operands") {
		t.Errorf("sync with -- and trailing token = %d (%q), want a usage error naming 3 operands", code, stderr)
	}
}

// TestInterspersedStateFlags covers resume/status with the run identifier
// before or after the options.
func TestInterspersedStateFlags(t *testing.T) {
	dir := t.TempDir()
	cases := [][]string{
		{"status", "no-such-run", "--state-dir", dir},
		{"status", "--state-dir", dir, "no-such-run"},
		{"resume", "no-such-run", "--state-dir", dir},
	}
	for _, args := range cases {
		code, _, stderr := run(t, args...)
		if code != ExitError {
			t.Errorf("Run(%v) exit = %d, want %d (stderr %q)", args, code, ExitError, stderr)
		}
		if !strings.Contains(stderr, "not found") {
			t.Errorf("Run(%v) stderr should report the missing run:\n%s", args, stderr)
		}
	}
	// More than one positional operand is still a usage error even with
	// trailing options.
	code, _, stderr := run(t, "status", "a", "b", "--state-dir", dir)
	if code != ExitUsage || !strings.Contains(stderr, "got 2 operands") {
		t.Errorf("status with two operands = %d (%q), want a usage error", code, stderr)
	}
}

// TestInvalidSSHOverrideIsUsageError checks an ssh override rsync's -e
// cannot represent is refused as configuration, before any remote work.
func TestInvalidSSHOverrideIsUsageError(t *testing.T) {
	src := tempSource(t)
	t.Setenv("CATSYNC_SSH", "/opt/with space/ssh")
	code, _, stderr := run(t, "sync", "--state-dir", t.TempDir(), src, "user@host:/data")
	if code != ExitUsage {
		t.Fatalf("exit = %d, want %d (stderr %q)", code, ExitUsage, stderr)
	}
	if !strings.Contains(stderr, "whitespace") {
		t.Errorf("stderr should explain the whitespace restriction:\n%s", stderr)
	}
}

func TestDaemonTransportFlagValidation(t *testing.T) {
	src := tempSource(t)
	cases := []struct {
		args []string
		want string
	}{
		{[]string{"--transport", "bogus"}, "--transport"},
		{[]string{"--daemon-port", "70000"}, "--daemon-port"},
		{[]string{"--daemon-transport", "tcp", "--quic-qlog", filepath.Join(t.TempDir(), "q.sqlog")}, "--quic-qlog requires"},
		{[]string{"--daemon-transport", "quic", "--remote-quic-qlog", "relative.sqlog"}, "absolute remote path"},
	}
	for _, tc := range cases {
		args := append([]string{"plan"}, tc.args...)
		args = append(args, src, "host:/data")
		code, _, stderr := run(t, args...)
		if code != ExitUsage {
			t.Errorf("args %v: exit = %d, want %d", tc.args, code, ExitUsage)
		}
		if !strings.Contains(stderr, tc.want) {
			t.Errorf("args %v: stderr lacks %q:\n%s", tc.args, tc.want, stderr)
		}
	}
	// A valid daemon configuration must parse (the missing ssh tool is a
	// runtime error only for bogus transport values, so use a fake ssh that
	// fails fast while still proving the flag set is accepted).
	t.Setenv("CATSYNC_SSH", filepath.Join(t.TempDir(), "no-ssh"))
	for _, extra := range [][]string{
		{"--transport", "daemon", "--daemon-port", "0", "--remote-catsyncd", "/opt/catsyncd"},
		{"--transport", "daemon", "--daemon-bootstrap", "ssh-forward", "--daemon-port", "43411"},
		{"--transport", "daemon", "--daemon-transport", "quic", "--daemon-port", "0"},
		{"--transport", "daemon", "--daemon-transport", "quic", "--daemon-port", "0",
			"--quic-qlog", filepath.Join(t.TempDir(), "local.sqlog"),
			"--remote-quic-qlog", "/tmp/remote.sqlog"},
	} {
		args := append([]string{"plan"}, extra...)
		args = append(args, "--state-dir", t.TempDir(), src, "host:/data")
		code, _, stderr := run(t, args...)
		if code == ExitUsage {
			t.Errorf("valid daemon flags %v rejected: %s", extra, stderr)
		}
	}
	// ssh-forward with an ephemeral port cannot work.
	code, _, stderr := run(t, "plan", "--transport", "daemon", "--daemon-bootstrap", "ssh-forward",
		"--daemon-port", "0", "--state-dir", t.TempDir(), src, "host:/data")
	if code != ExitUsage || !strings.Contains(stderr, "fixed --daemon-port") {
		t.Errorf("ssh-forward with port 0: exit=%d stderr=%q", code, stderr)
	}
}

func TestQUICFallbackHint(t *testing.T) {
	var buf strings.Builder
	opts := &Options{Transport: "daemon", DaemonTransport: "quic"}
	printQUICFallbackHint("copy", opts, nil, &buf)
	got := buf.String()
	for _, want := range []string{
		"no automatic fallback", "--daemon-transport tcp --daemon-port 43411",
		"--transport ssh", "--quic-qlog",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("hint lacks %q: %s", want, got)
		}
	}
	buf.Reset()
	printQUICFallbackHint("copy", &Options{Transport: "daemon", DaemonTransport: "tcp"}, nil, &buf)
	if buf.Len() != 0 {
		t.Errorf("TCP transport produced a QUIC hint: %q", buf.String())
	}
}
