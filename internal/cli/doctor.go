package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"time"

	"github.com/dotfrankruan/CatSync/internal/sshmux"
)

// defaultProbeTimeout bounds each external version probe so doctor stays
// responsive even when an installed tool hangs.
const defaultProbeTimeout = 5 * time.Second

// toolSpec describes one external tool doctor looks for.
type toolSpec struct {
	name        string
	required    bool
	versionArgs []string
	purpose     string
}

// doctorTools lists the tools CatSync shells out to, in display order.
// Both rsync and ssh are required: rsync covers the conservative and native
// small-file stages; ssh drives the native multistream large-file backend
// (system OpenSSH SFTP subsystem) and remote metadata commands. No other
// external tool is needed.
var doctorTools = []toolSpec{
	{name: "rsync", required: false, versionArgs: []string{"--version"}, purpose: "needed for updated files, mirror reconciliation, and the fastest small-file batches; new files also transfer over native SFTP without it"},
	{name: "ssh", required: true, versionArgs: []string{"-V"}, purpose: "required remote transport (native multistream large-file backend runs over its SFTP subsystem)"},
}

// toolReport records the outcome of probing one tool.
type toolReport struct {
	spec    toolSpec
	found   bool
	path    string
	version string
	output  string
	detail  string
}

// runDoctorCommand implements the doctor command.
func runDoctorCommand(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("doctor", `Usage: catsync doctor [options]

Check that the external tools catsync relies on are installed and report
their versions. Both tools are required: missing rsync or ssh fails the
check.

Options:
`, stderr)
	opts := defaultOptions()
	fs.BoolVar(&opts.Verbose, "verbose", false, "print full version output instead of the first line")
	fs.BoolVar(&opts.Quiet, "quiet", false, "only report problems")
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	if opts.Quiet && opts.Verbose {
		fmt.Fprintln(stderr, "catsync: doctor: --quiet and --verbose cannot be used together")
		return ExitUsage
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(stderr, "catsync: doctor: unexpected operand %q\n", fs.Arg(0))
		fs.Usage()
		return ExitUsage
	}
	return runDoctor(stdout, stderr, opts, defaultProbeTimeout)
}

// probeTool locates one tool and runs its bounded version command. A tool
// that exists but fails or times out its version probe is still reported as
// found, with detail explaining the degraded probe.
func probeTool(spec toolSpec, timeout time.Duration) toolReport {
	rep := toolReport{spec: spec}
	path, err := exec.LookPath(spec.name)
	if err != nil {
		rep.detail = "not found in PATH"
		return rep
	}
	rep.found = true
	rep.path = path

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, path, spec.versionArgs...).CombinedOutput()
	rep.output = string(out)
	rep.version = firstLine(rep.output)
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		rep.detail = fmt.Sprintf("version probe timed out after %s", timeout)
	case err != nil:
		rep.detail = fmt.Sprintf("version probe failed: %v", err)
	}
	return rep
}

// runDoctor probes every known tool and prints a per-tool report. It returns
// a nonzero exit code only when a required tool (rsync or ssh) is missing.
func runDoctor(stdout, stderr io.Writer, opts Options, timeout time.Duration) int {
	var missing []string
	sshVersion := ""
	for _, spec := range doctorTools {
		rep := probeTool(spec, timeout)
		printToolReport(stdout, rep, opts)
		if spec.name == "ssh" {
			sshVersion = rep.output
		}
		if rep.spec.required && !rep.found {
			missing = append(missing, rep.spec.name)
		}
		if spec.name == "rsync" && rep.found && opts.Quiet {
			// A non-GNU rsync is worth reporting even in quiet mode: sync
			// cannot mirror ACLs or extended attributes with it.
			if !gnuRsyncAvailable(rep.path, timeout) {
				fmt.Fprintln(stderr, "catsync: doctor: the rsync in PATH lacks GNU options (--acls/--xattrs); `catsync sync` needs GNU rsync (on macOS: brew install rsync, then put it first in PATH)")
			}
		}
		if spec.name == "rsync" && rep.found && !opts.Quiet {
			if !gnuRsyncAvailable(rep.path, timeout) {
				fmt.Fprintln(stdout, "         warning: this rsync lacks --acls/--xattrs (Apple openrsync?); `catsync sync` needs GNU rsync (macOS: brew install rsync)")
			}
		}
	}
	if len(missing) > 0 {
		fmt.Fprintf(stderr, "catsync: doctor: missing required tools: %s\n", strings.Join(missing, ", "))
		return ExitError
	}
	if !opts.Quiet {
		fmt.Fprintln(stdout, sshMuxReport(sshVersion))
		fmt.Fprintln(stdout, "doctor: all required tools are available")
	}
	if opts.Verbose && !opts.Quiet {
		fmt.Fprintln(stdout, "daemon transport: install catsyncd yourself on each remote host (CatSync never does);")
		fmt.Fprintln(stdout, "                  remote native transfers need OpenSSH sftp-server, small batches and mirror need rsync")
		fmt.Fprintln(stdout, "                  check a remote host with: catsync daemon probe USER@HOST")
		fmt.Fprintln(stdout, "                  experimental QUIC data transport: --daemon-transport quic (UDP, direct bootstrap only)")
	}
	return ExitOK
}

// sshMuxReport describes connection multiplexing from the platform and the
// ssh -V output already collected, without connecting anywhere.
func sshMuxReport(sshVersion string) string {
	const label = "ssh-mux "
	switch {
	case !sshmux.Supported():
		return label + "off      not supported on this platform; every ssh command opens its own connection"
	case strings.Contains(sshVersion, "OpenSSH"):
		return label + "auto     short remote commands share one private ControlMaster connection per run and data streams opt out, " +
			"unless ssh_config sets a ControlPath for the host (then yours is used as configured); --ssh-mux off disables"
	default:
		return label + "unknown  ssh does not report OpenSSH; if ssh -G or the master fails, catsync warns and connects directly per command"
	}
}

// gnuRsyncAvailable reports whether prog accepts the GNU-only options the
// mirror reconciliation uses. Apple's openrsync does not.
func gnuRsyncAvailable(prog string, timeout time.Duration) bool {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, prog, "--help").CombinedOutput()
	if err != nil {
		return false
	}
	return strings.Contains(string(out), "--acls")
}

// printToolReport renders one probe result. Missing tools are always shown
// (they are the point of the report); found tools are hidden by --quiet.
func printToolReport(w io.Writer, rep toolReport, opts Options) {
	if !rep.found {
		kind := "optional"
		if rep.spec.required {
			kind = "REQUIRED"
		}
		fmt.Fprintf(w, "%-7s missing  %s: %s\n", rep.spec.name, kind, rep.spec.purpose)
		return
	}
	if opts.Quiet {
		return
	}
	info := rep.version
	if rep.detail != "" {
		if info != "" {
			info = info + " (" + rep.detail + ")"
		} else {
			info = rep.detail
		}
	}
	if info == "" {
		info = "version unknown"
	}
	fmt.Fprintf(w, "%-7s ok       %s: %s\n", rep.spec.name, rep.path, info)
	if opts.Verbose && rep.output != "" {
		for _, line := range strings.Split(strings.TrimRight(rep.output, "\n"), "\n") {
			fmt.Fprintf(w, "         | %s\n", line)
		}
	}
}

// firstLine returns the first non-empty-looking line of s, trimmed.
func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	return strings.TrimSpace(s)
}
