package cli

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/dotfrankruan/CatSync/internal/executor"
	"github.com/dotfrankruan/CatSync/internal/planner"
	"github.com/dotfrankruan/CatSync/internal/state"
	"github.com/dotfrankruan/CatSync/internal/target"
)

// executorConfig maps the shared options and operands to an executor
// configuration. Program overrides come from the CATSYNC_* environment
// (diagnostics and tests); they are never printed. With --quiet the
// executor's progress output is discarded; errors always reach stderr.
func (o *Options) executorConfig(transfer target.Transfer, stdout, stderr io.Writer) executor.Config {
	execOut := stdout
	if o.Quiet {
		execOut = nil
	}
	return executor.Config{
		Direction:          transfer.Direction,
		SourceDir:          transfer.LocalPath,
		SourceFile:         transfer.LocalFile,
		Dest:               transfer.Remote,
		Backend:            state.Backend(o.Backend),
		DryRun:             o.DryRun,
		Fresh:              o.Fresh,
		IPv6:               o.IPv6,
		Port:               o.Port,
		SSHMux:             o.SSHMux,
		Verify:             o.Verify,
		Jobs:               o.Jobs,
		Streams:            o.Streams,
		LargeThreshold:     uint64(o.LargeThreshold),
		StateDir:           o.StateDir,
		Programs:           programsFromEnv(),
		Stdout:             execOut,
		Stderr:             stderr,
		Progress:           progressEnabled(o.Progress, o.Quiet, stderr),
		ProgressTerminal:   progressTerminal(o.Progress, o.Quiet, stderr),
		AuthRetry:          authRetry(o.OnAuthFailure),
		Prompt:             authPrompt(o, stderr),
		Transport:          o.Transport,
		DaemonPort:         o.DaemonPort,
		DaemonTransport:    o.DaemonTransport,
		DaemonBootstrap:    o.DaemonBootstrap,
		RemoteCatsyncd:     o.RemoteCatsyncd,
		DaemonListen:       o.DaemonListen,
		DaemonAddr:         o.DaemonAddr,
		QUICQLogPath:       o.QuicQLog,
		RemoteQUICQLogPath: o.RemoteQuicQLog,
		DaemonExplicit:     o.Explicit,
	}
}

// authRetry maps --on-auth-failure to the interactive retry limit.
func authRetry(mode string) int {
	if mode == "retry" {
		return 5
	}
	return 0
}

// authPrompt builds the interactive re-authentication question. It only
// prompts on a terminal: without one there is nobody to ask, so the run fails
// with the actionable resume message instead of blocking.
func authPrompt(o *Options, stderr io.Writer) func(string) (bool, error) {
	f, ok := stderr.(*os.File)
	if !ok {
		return nil
	}
	fi, err := f.Stat()
	if err != nil || fi.Mode()&os.ModeCharDevice == 0 {
		return nil
	}
	return func(question string) (bool, error) {
		fmt.Fprintf(stderr, "catsync: %s [y/N]: ", question)
		reader := bufio.NewReader(os.Stdin)
		line, rerr := reader.ReadString('\n')
		if rerr != nil && line == "" {
			return false, nil
		}
		answer := strings.ToLower(strings.TrimSpace(line))
		return answer == "y" || answer == "yes", nil
	}
}

// printQUICFallbackHint makes an explicit QUIC failure actionable. QUIC is
// opt-in, so CatSync never silently switches transports: the operator decides
// whether to retry over pinned-mTLS TCP on the standard daemon port or to use
// the historical SSH data path.
func printQUICFallbackHint(command string, opts *Options, run *state.Run, stderr io.Writer) {
	if opts == nil {
		return
	}
	used := opts.DaemonTransport == "quic"
	daemon := opts.Transport == "daemon"
	if run != nil {
		used = used || run.Config.DaemonTransport == "quic"
		daemon = daemon || run.Config.Transport == "daemon"
	}
	if !used || !daemon {
		return
	}
	fmt.Fprintln(stderr, "catsync: QUIC data transport failed; no automatic fallback was performed.")
	fmt.Fprintf(stderr, "catsync: to retry over pinned-mTLS TCP on port 43411: re-run with --transport daemon --daemon-transport tcp --daemon-port 43411\n")
	fmt.Fprintf(stderr, "catsync: to use the historical SSH data path instead: re-run with --transport ssh\n")
	fmt.Fprintf(stderr, "catsync: to keep diagnosing QUIC: add --quic-qlog PATH (and --remote-quic-qlog ABS_REMOTE_PATH)\n")
	fmt.Fprintf(stderr, "catsync: the failed run is resumable; %s saves no data to the destination without an explicit retry.\n", command)
}

func progressEnabled(mode string, quiet bool, w io.Writer) bool {
	if quiet || mode == "never" {
		return false
	}
	return mode == "always" || progressTerminal(mode, quiet, w)
}

func progressTerminal(mode string, quiet bool, w io.Writer) bool {
	if quiet || mode == "never" {
		return false
	}
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	fi, err := f.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}

// programsFromEnv reads the CATSYNC_<TOOL> program overrides for the
// programs CatSync itself starts (ssh and rsync). They exist for
// diagnostics and tests; values are paths or program names and are never
// printed. There is no override for the large-file backend: it is native
// multistream over the system ssh.
func programsFromEnv() executor.Programs {
	return executor.Programs{
		SSH:   os.Getenv("CATSYNC_SSH"),
		Rsync: os.Getenv("CATSYNC_RSYNC"),
	}
}

// runPlan executes the plan command: discover, collect the remote manifest
// (with the conservative fallback), plan, and print a summary. Nothing is
// transferred and no run state is written.
func runPlan(ctx context.Context, cfg executor.Config, opts *Options, stdout, stderr io.Writer) int {
	out, err := executor.Plan(ctx, cfg)
	if err != nil {
		fmt.Fprintf(stderr, "catsync: plan: %v\n", err)
		return exitForError(err)
	}
	printPlan(stdout, out, opts)
	return ExitOK
}

// printPlan renders the plan summary.
func printPlan(w io.Writer, out *executor.PlanOutcome, opts *Options) {
	counts := out.Result.Counts()
	byBackend := map[state.Backend]int{}
	var unsupported []string
	for _, d := range out.Result.Decisions {
		if d.Status == planner.StatusPending {
			byBackend[d.Backend]++
		}
		if d.Status == planner.StatusUnsupported {
			unsupported = append(unsupported, d.Path)
		}
	}
	if out.ResumeRunID != "" {
		fmt.Fprintf(w, "note: interrupted run %s matches this source and destination; copy/sync will resume it instead of transferring again (use --fresh to start over)\n", out.ResumeRunID)
	}
	fmt.Fprintf(w, "plan: %d source entry(ies)\n", len(out.Result.Decisions))
	if out.SourceFile != "" {
		fmt.Fprintf(w, "source: single file %s (root %s)\n", out.SourceFile, out.SourceRoot)
	}
	if out.ManifestKnown {
		if out.Direction == target.RemoteToLocal {
			fmt.Fprintln(w, "destination metadata: authoritative (local destination scanned)")
		} else {
			fmt.Fprintln(w, "destination metadata: authoritative (remote manifest collected)")
		}
	} else {
		fmt.Fprintln(w, "destination metadata: UNKNOWN — conservative fallback, every transferable file routes to rsync")
	}
	fmt.Fprintf(w, "to transfer: %d file(s), %d logical source bytes (not a network-traffic estimate)\n",
		counts[planner.StatusPending], out.LogicalBytes)
	fmt.Fprintf(w, "  native small-file (parallel rsync): %d\n", byBackend[state.BackendFPSync])
	fmt.Fprintf(w, "  native small-file (SFTP, rsync unavailable): %d\n", byBackend[state.BackendSFTP])
	fmt.Fprintf(w, "  native multistream (large new files): %d\n", byBackend[state.BackendMSCP])
	fmt.Fprintf(w, "  rsync (conservative): %d\n", byBackend[state.BackendRsync])
	fmt.Fprintf(w, "skipped (unchanged): %d\n", counts[planner.StatusSkipped])
	fmt.Fprintf(w, "unsupported (symlink/special/scan error): %d\n", counts[planner.StatusUnsupported])
	if opts.Verbose {
		for _, d := range out.Result.Decisions {
			fmt.Fprintf(w, "  %-11s %-6s %8d  %s — %s\n", d.Status, d.Backend, d.Size, d.Path, d.Reason)
		}
	} else if len(unsupported) > 0 {
		for _, p := range unsupported {
			fmt.Fprintf(w, "  unsupported: %s\n", p)
		}
	}
	fmt.Fprintln(w, "no data was transferred (plan only)")
}

// runSync executes copy or sync and prints the run summary.
func runSync(ctx context.Context, command string, cfg executor.Config, opts *Options, stdout, stderr io.Writer) int {
	run, err := executor.Sync(ctx, cfg)
	if err != nil {
		fmt.Fprintf(stderr, "catsync: %s: %v\n", command, err)
		printQUICFallbackHint(command, opts, run, stderr)
		if run != nil {
			fmt.Fprintf(stderr, "catsync: %s: run %s is recorded; inspect with 'catsync status %s'\n", command, run.ID, run.ID)
		}
		return exitForError(err)
	}
	printRunSummary(stdout, run, opts)
	warnUnsupported(stderr, command, run)
	return ExitOK
}

// runResume executes the resume command.
func runResume(ctx context.Context, opts *Options, id string, stdout, stderr io.Writer) int {
	execOut := stdout
	if opts.Quiet {
		execOut = nil
	}
	cfg := executor.Config{
		StateDir: opts.StateDir,
		Programs: programsFromEnv(),
		// Concurrency overrides: zero keeps the run's recorded values.
		Jobs:               opts.Jobs,
		Streams:            opts.Streams,
		SSHMux:             opts.SSHMux,
		Stdout:             execOut,
		Stderr:             stderr,
		Progress:           progressEnabled(opts.Progress, opts.Quiet, stderr),
		ProgressTerminal:   progressTerminal(opts.Progress, opts.Quiet, stderr),
		AuthRetry:          authRetry(opts.OnAuthFailure),
		Prompt:             authPrompt(opts, stderr),
		Transport:          opts.Transport,
		DaemonPort:         opts.DaemonPort,
		DaemonTransport:    opts.DaemonTransport,
		DaemonBootstrap:    opts.DaemonBootstrap,
		RemoteCatsyncd:     opts.RemoteCatsyncd,
		DaemonListen:       opts.DaemonListen,
		DaemonAddr:         opts.DaemonAddr,
		QUICQLogPath:       opts.QuicQLog,
		RemoteQUICQLogPath: opts.RemoteQuicQLog,
		DaemonExplicit:     opts.Explicit,
	}
	run, err := executor.Resume(ctx, cfg, id)
	if err != nil {
		fmt.Fprintf(stderr, "catsync: resume: %v\n", err)
		printQUICFallbackHint("resume", opts, run, stderr)
		return exitForError(err)
	}
	printRunSummary(stdout, run, opts)
	warnUnsupported(stderr, "resume", run)
	return ExitOK
}

// printRunSummary renders the final counts of a finished sync or resume.
// Unsupported entries are always called out, even without --verbose: they
// need a transfer the MVP cannot perform and must not look like skipped
// work.
func printRunSummary(w io.Writer, run *state.Run, opts *Options) {
	var counts map[state.Status]int = map[state.Status]int{}
	byBackend := map[state.Backend]int{}
	for _, t := range run.Tasks {
		counts[t.Status]++
		byBackend[t.Backend]++
	}
	if run.Config.DryRun {
		fmt.Fprintf(w, "run %s: dry run — no data was transferred\n", run.ID)
	} else {
		fmt.Fprintf(w, "run %s: %s\n", run.ID, run.Status)
	}
	fmt.Fprintf(w, "  completed %d, pending %d, failed %d, skipped %d, unsupported %d (of %d tasks)\n",
		counts[state.StatusCompleted], counts[state.StatusPending],
		counts[state.StatusFailed], counts[state.StatusSkipped],
		counts[state.StatusUnsupported], len(run.Tasks))
	if n := counts[state.StatusUnsupported]; n > 0 {
		fmt.Fprintf(w, "  unsupported %d — NOT transferred (symlinks, special files, or scan errors)\n", n)
		if !opts.Verbose {
			for _, p := range unsupportedPaths(run, 5) {
				fmt.Fprintf(w, "    %s\n", p)
			}
		}
	}
	if opts.Verbose {
		for _, t := range run.Tasks {
			line := fmt.Sprintf("  %-9s %-6s %8d  %s", t.Status, t.Backend, t.Size, t.Path)
			if t.Error != "" {
				line += " — " + t.Error
			}
			fmt.Fprintln(w, line)
		}
	}
}

// unsupportedPaths returns up to max unsupported task paths, for concise
// reporting.
func unsupportedPaths(run *state.Run, max int) []string {
	var out []string
	for _, t := range run.Tasks {
		if t.Status != state.StatusUnsupported {
			continue
		}
		out = append(out, t.Path)
		if len(out) >= max {
			break
		}
	}
	return out
}

// warnUnsupported prints the non-verbose warning for runs that completed but
// left unsupported source entries untransferred. It never changes the exit
// status: unsupported entries are a documented MVP limitation, reported
// loudly rather than folded into skipped or completed work.
func warnUnsupported(w io.Writer, command string, run *state.Run) {
	n := 0
	for _, t := range run.Tasks {
		if t.Status == state.StatusUnsupported {
			n++
		}
	}
	if n == 0 {
		return
	}
	paths := unsupportedPaths(run, 5)
	msg := strings.Join(paths, ", ")
	if n > len(paths) {
		msg += fmt.Sprintf(", and %d more", n-len(paths))
	}
	fmt.Fprintf(w, "catsync: %s: warning: %d unsupported source entrie(s) were NOT transferred: %s\n", command, n, msg)
	fmt.Fprintf(w, "catsync: %s: see 'catsync plan' for details; symlinks and special files are not supported by this MVP\n", command)
}

// statusView renders a run for the status command without mutating it.
func printRunStatus(w io.Writer, run *state.Run, verbose bool) {
	fmt.Fprintf(w, "run %s: %s\n", run.ID, run.Status)
	fmt.Fprintf(w, "  source:      %s\n", run.Source.String())
	fmt.Fprintf(w, "  destination: %s\n", run.Destination.String())
	fmt.Fprintf(w, "  created:     %s\n", run.CreatedAt.Format("2006-01-02 15:04:05 UTC"))
	fmt.Fprintf(w, "  updated:     %s\n", run.UpdatedAt.Format("2006-01-02 15:04:05 UTC"))
	if run.FinishedAt != nil {
		fmt.Fprintf(w, "  finished:    %s\n", run.FinishedAt.Format("2006-01-02 15:04:05 UTC"))
	}
	mode := "copy"
	if run.Config.Mirror {
		mode = "sync"
	}
	fmt.Fprintf(w, "  config:      mode=%s direction=%s backend=%s verify=%s jobs=%d streams=%d threshold=%d ipv6=%v port=%d dry_run=%v\n",
		mode,
		run.Config.Direction.Effective(), run.Config.Backend, run.Config.Verify, run.Config.Jobs, run.Config.Streams,
		run.Config.LargeThreshold, run.Config.IPv6, run.Config.Port, run.Config.DryRun)
	if t := run.Config.Transport; t != "" && t != "ssh" {
		fmt.Fprintf(w, "  transport:   %s (port=%d, bootstrap=%s, catsyncd=%s)\n",
			t, run.Config.DaemonPort, run.Config.DaemonBootstrap, run.Config.RemoteCatsyncd)
	}
	if run.Config.Mirror {
		fmt.Fprintf(w, "  mirror:      reconciled=%v (destination-only deletion uses rsync --delete-delay)\n", run.MirrorReconciled)
	}
	counts := map[state.Status]int{}
	byBackend := map[state.Backend]int{}
	checkpoints := 0
	for _, t := range run.Tasks {
		counts[t.Status]++
		byBackend[t.Backend]++
		if t.Checkpoint != "" {
			checkpoints++
		}
	}
	fmt.Fprintf(w, "  tasks:       %d total — completed %d, pending %d, failed %d, skipped %d, unsupported %d\n",
		len(run.Tasks), counts[state.StatusCompleted], counts[state.StatusPending],
		counts[state.StatusFailed], counts[state.StatusSkipped], counts[state.StatusUnsupported])
	if n := counts[state.StatusUnsupported]; n > 0 {
		fmt.Fprintf(w, "  unsupported: %d (NOT transferred: symlinks, special files, or scan errors)\n", n)
	}
	fmt.Fprintf(w, "  backends:    native-small %d, native-small-sftp %d, native-large %d, rsync %d\n",
		byBackend[state.BackendFPSync], byBackend[state.BackendSFTP], byBackend[state.BackendMSCP], byBackend[state.BackendRsync])
	if run.FPSyncRunID != "" {
		// Old runs recorded helper run fields; they are kept visible for
		// diagnostics, but nothing reads them.
		fmt.Fprintf(w, "  legacy run metadata: %s (state dir %s)\n", run.FPSyncRunID, run.FPSyncStateDir)
	}
	if checkpoints > 0 {
		fmt.Fprintf(w, "  checkpoints: %d retained (resume artifacts)\n", checkpoints)
	}
	if run.Error != "" {
		fmt.Fprintf(w, "  error:       %s\n", run.Error)
	}
	if verbose {
		for _, t := range run.Tasks {
			line := fmt.Sprintf("    %-9s %-6s %8d  %s", t.Status, t.Backend, t.Size, t.Path)
			var extras []string
			if t.Error != "" {
				extras = append(extras, t.Error)
			}
			if t.Checkpoint != "" {
				extras = append(extras, "checkpoint "+t.Checkpoint)
			}
			if len(extras) > 0 {
				line += " — " + strings.Join(extras, "; ")
			}
			fmt.Fprintln(w, line)
		}
	}
}

// runStatus implements the status command: it reads a run without mutating
// it and prints the summary.
func runStatus(opts *Options, id string, stdout, stderr io.Writer) int {
	store, err := state.NewStore(opts.StateDir)
	if err != nil {
		fmt.Fprintf(stderr, "catsync: status: %v\n", err)
		return ExitUsage
	}
	var run *state.Run
	if id == "" {
		run, err = store.Latest()
	} else {
		run, err = store.Load(id)
	}
	if err != nil {
		fmt.Fprintf(stderr, "catsync: status: %v\n", err)
		return ExitError
	}
	printRunStatus(stdout, run, opts.Verbose)
	return ExitOK
}
