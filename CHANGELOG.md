# Changelog

All notable changes to CatSync are listed here. Versions follow
[Semantic Versioning](https://semver.org/); before 1.0, a minor version may
change behavior.

## [v0.3.2] — 2027-01-01

Bug fixes for the daemon transport, rsync progress and pure small-file
runs, plus security updates to the Go toolchain and dependencies. No flags,
state formats or exit codes changed.

### Bug fixes

- **A cancelled rsync batch on `--transport daemon` could hang catsync at
  exit.** *(#31)*
  - When the local rsync process went away, the copier reading its output
    stopped. The remote session's reader then blocked writing output nobody
    read, never closed the error stream, and shutdown waited on it forever.
  - Closing a session now also closes both output pipes, and the copier
    keeps draining output after rsync is gone.

- **`--transport daemon` ignored an ssh_config host alias for direct data.**
  - The SSH bootstrap used the alias correctly, but the direct mTLS data
    sockets asked DNS for it and failed with `lookup <alias>: no such host`.
  - Direct daemon runs now read the effective `HostName` with `ssh -G`
    (without connecting); explicit `--daemon-addr` and IP literals are
    unchanged. Proxy settings are called out because the direct data socket
    does not use SSH's proxy chain.
- **rsync byte progress stayed at 0 B on current rsync progress2 output,
  and files stayed at 0 until a whole 2000-file batch finished.**
  - rsync 3.5.2 emits `3,000,000B 100%` (with a thousands separator and a
    `B` suffix) even without `-h`; the parser only accepted bare integers, so
    every --info=progress2 line was discarded as unrecognized.
  - Byte fields now accept comma-grouped integers and byte units. The xfr#
    counter gives live per-file completion; when a batch exits, the display
    reconciles that optimistic count against the final post-transfer count
    (including cancelled/failed siblings).
- **A pure small-file transfer could fail every parallel-rsync batch at once
  and report them as separate rsync failures.**
  - When only `parallel-rsync` had work (for example 42k small files and no
    large files), stage overlap was off, so the SSH login limit and the
    dropped-login retry were both off too. `--jobs 32` could launch 22 rsync
    batches at once; one connection dropped before any bytes arrived, and the
    fail-fast stage cancellation then sent SIGTERM/SIGHUP to every sibling.
  - Standalone SSH parallel-rsync batches now use the same 4-at-a-time login
    gate as overlapping stages, and a login dropped before any remote data
    (exit 255, `0 bytes received so far`) is retried twice with backoff even
    without overlap. A permanent failure still fails the stage safely and
    leaves it resumable.
  - Cancelled siblings no longer print their termination stderr as separate
    errors; the original failing batch remains the reported cause.

### Security and dependencies

- **Go toolchain 1.26.12** fixes standard-library vulnerabilities reachable
  from CatSync's daemon transport (GO-2026-7049, GO-2026-7051,
  GO-2026-7052).
- **Dependency updates:**
  - `golang.org/x/net` v0.63.0 → v0.64.0, `golang.org/x/crypto` v0.59.0 →
    v0.60.0
  - `golang.org/x/sys` v0.50.0 → v0.51.0 *(#27)*
  - `github.com/quic-go/quic-go` v0.66.0 → v0.67.0 *(#28)*
  - CI: `golangci/golangci-lint-action` v9 → v10 *(#29)*

### Development and CI

- Two timing-dependent tests no longer fail on slow CI runners. *(#30)*

## [v0.3.1] — 2026-12-04

Display fixes for the progress line. Transfers, state and exit codes are
unchanged from v0.3.0.

### Bug fixes

- **The "files N/M done" counter missed files sent by rsync.** *(#23)*
  - Only files sent over SFTP were counted. A run with 107 small files
    (parallel-rsync) and 10 large files ended with `files 10/117 done`, even
    though all 117 were transferred and the summary said `completed 117`.
  - Files sent by the parallel-rsync batches and the conservative rsync
    stage are now counted when their transfer finishes, the same point at
    which SFTP files are counted.
  - Present since the counter was added, so v0.2.0 and v0.3.0 are affected.
- **Progress frames ran together on narrow terminals.** *(#24)*
  - A line wider than the terminal wrapped, and each redraw left the
    wrapped rows behind.
  - Every line is now cut to the terminal's width, read before each redraw
    so resizing works. Wide characters and emoji count as two columns.
- **The final line showed an impossible speed, such as
  `Current Speed 5.0 TiB/s`.** *(#24)*
  - The last frame divided bytes not yet reported by the milliseconds since
    the previous tick.
  - The final line now shows the run's `Average Speed`.

## [v0.3.0] — 2026-12-03

This release reworks how CatSync opens and uses connections. A transfer
starts moving data after the first login, instead of after every login. It
reuses those connections across files, and it runs small-file and large-file
work at the same time. Several interrupt and resume bugs are also fixed,
including two that could report a run as complete when it was not.

> **Upgrading:** state files written by v0.2.0 load and resume unchanged.
> After a hard crash, see [run-state journal](#run-state-journal) for how
> older binaries treat the new state. No flag was removed or renamed.

### Faster transfers

#### Data starts on the first SFTP session
*(#12)*

Before, every large file waited until all `--streams` SFTP sessions had
logged in. Each file then opened its own fresh set and closed it afterwards.
Now:

- **One shared session pool per native stage**, reused by every file in the
  stage. It is sized `min(files, --jobs) × --streams`, capped at 64.
- **Copying starts as soon as the first session is ready.** Later sessions
  join files that are already copying. Each running file gets its own
  sessions where possible, and sessions freed by a finished file go to the
  next one.
- **Background logins run up to 4 at a time.** That keeps CatSync well under
  OpenSSH's default `MaxStartups 10`. For the daemon transport the limit is
  `min(4, MaxPendingHandshake/2)`.
- **A failed later login means fewer streams for that file, not a failed
  file.** A session that dies is never handed out again.
- **Password and PIN prompts never appear during progress.**
  - Session 0 logs in as before and may prompt.
  - Session 1 is a test login with `BatchMode=yes`. If it succeeds, the rest
    log in in the background without prompting.
  - If it fails, every session logs in up front before any progress output,
    as in v0.2.0. The hardlink routing check needs only session 0.

Local fake-ssh measurement (150 ms per login, 2 × 64 MiB, 4 streams): the
first byte is written after 0.31 s instead of 0.62 s.

#### One ssh connection for short commands: `--ssh-mux auto|off`
*(#11)*

CatSync runs many short ssh commands besides the data streams: `find`,
`mkdir -p`, `touch`, `test -ef` and the hash helpers. Each one used to make a
new TCP connection and log in again.

Over the ssh transport, these commands now share one private, per-run
OpenSSH ControlMaster. The master logs in once, before progress output
starts.

- **Data streams opt out.** `ssh -s sftp` and rsync's `-e ssh` use
  `ControlMaster=no ControlPath=none`, so each stream keeps its own TCP
  connection and its throughput.
- **Server session limits.** At most 2 commands use the master at once,
  which fits a hardened `MaxSessions 2`. A command the server refuses is
  retried once over a direct connection, only when it is safe to repeat.
- **Your own ControlMaster wins.** If `ssh -G` shows a ControlPath for the
  host, CatSync behaves exactly like `--ssh-mux off` for that run and prints
  a notice. This keeps MFA and bastion setups working as before.
- **Lifecycle.**
  - The socket lives in a private 0700 directory under `/tmp`.
  - `ControlPersist` is 60 s, kept alive by a local probe during long runs.
  - Cleanup runs on success, error, SIGINT, SIGTERM, SIGHUP and a second
    signal.
  - `--dry-run` and `plan` never start a master.
- **Security.** While the run lasts, any process running as the same user
  can use the master's authenticated session. This is the same exposure as
  an ssh-agent socket.
- **`--ssh-mux off`** restores the v0.2.0 ssh command lines exactly.
- Unix only. Windows behavior is unchanged.

#### Small-file and large-file stages run at the same time
*(#13)*

`native-small`, `parallel-rsync` and `native-large` now overlap, so a run
takes about as long as its longest stage instead of the sum of all three.
The conservative `rsync` stage, `mirror-reconcile` and `verification` still
run strictly after them. `mirror-reconcile` is the only stage that deletes,
and it still runs only when no stage failed.

- **Prompt safety.** Over ssh, stages overlap only after a test login with
  `BatchMode=yes` succeeds within 15 s. During the overlap, every ssh command
  CatSync starts uses `BatchMode=yes`. Otherwise the stages run one after
  another, as before.
- **One connection budget.** rsync processes and SFTP sessions share
  `min(--jobs × --streams, 64)` connections. One run-wide limit allows 4
  logins at a time.
- **Dropped rsync logins.** An rsync batch whose ssh login was dropped
  before anything was received is retried, at most twice.
- **Auth failures with `--on-auth-failure retry`.** The single prompt comes
  after all overlapping stages end. The failed stages are then retried one at
  a time.

#### Run-state journal
*(#20)*

CatSync used to rewrite and fsync the whole run state after every completed
file. The total work grew with the square of the file count, and it
dominated runs with many files.

- **Incremental saves.** The state is now an append-only journal of the
  tasks that changed, with checksummed records. Saves that happen at the same
  moment share one fsync. A caller still never continues before its own
  change is on disk, so crash-safety ordering is unchanged.
- **Compaction.** The journal is compacted into a new snapshot when it grows
  past 1 MiB and twice the snapshot size.
- **Clean exits.** After a normal exit, a failure, or a single Ctrl-C, the
  state is written back as a plain v0.2.0-format file.
- **After a hard crash** (SIGKILL, power loss, or a second signal), the state
  stays in the new format: version 2 plus a journal.
  - v0.2.0 binaries refuse it with `unsupported schema version`, including in
    `status`. They never resume from a stale snapshot.
  - Resuming with v0.3.0 converts it back.

Local benchmark: saving 1,000 task completions takes 0.66–2.59 s instead of
10.2 s. Real OpenSSH over loopback, 1,500 small files plus 4 × 40 MiB:
median 8.57 s instead of 22.75 s.

#### Daemon transport: TLS resumption and RPC keep-alive
*(#10)*

These changes make each extra TCP connection of `--transport daemon`
cheaper. Security is unchanged.

- **TLS 1.3 session resumption** on TCP.
  - Ticket keys are in memory and belong to one run. Tickets can't be used
    against another run or another `catsyncd`.
  - Pinning runs in `VerifyConnection`, which Go also runs on resumed
    handshakes.
  - There is no 0-RTT, and QUIC issues no tickets.
- **HTTP keep-alive for control RPCs**, with one idle connection.
  - At `--max-conns`, the server evicts idle RPC connections, including
    unused pooled ones, instead of refusing data connections.
  - Only routes on an explicit replay allowlist may be retried on a stale
    connection.
- **Capacity check.** The `--max-conns` check now counts RPC connections.
  A budget that is too small is rejected up front with `CONNECTION_LIMIT`.
- **Clearer errors.** A connection closed for capacity or because of a
  cancel is no longer reported as `TLS_PEER_MISMATCH`.
- **Timing.** New `data_dial` events record per-dial time and whether the
  dial resumed.

### Bug fixes

- **Files could be left untransferred while the run reported success.**
  *(#13)*
  - The old stage order ran `parallel-rsync` before `native-small`. Files
    that `native-small` handed to rsync (no `hardlink@openssh.com` on the
    server) were never sent.
  - The stage order is fixed, late work is rerun.
  - A run can no longer finish as completed while any file is still pending.
- **Ctrl-C during verification was ignored.** *(#18)*
  - The run kept going and finished with exit 0. On a real server it took
    16.9 s to finish after the signal.
  - It now stops within about 0.03 s, exits 1, and leaves a resumable run.
  - The conservative rsync stage had the same problem.
  - With a verify mode set, resume now re-checks files that already exist at
    the destination, instead of trusting size and mtime.
- **Ctrl-C during planning recorded a slow all-rsync plan.** *(#16)*
  - An interrupted remote file listing was treated as "manifest
    unavailable".
  - Now no run is recorded, and the next command plans normally.
  - A remote without GNU `find` still falls back to rsync as before.
- **Interrupts could leave `.catsync-tmp-*` files on the remote.** *(#13)*
  - In testing, 34 of 50 interrupt-then-resume runs left one behind.
  - Cleanup now finishes after an interrupt, capped at 5 s.
  - Resume removes leftovers that its checkpoint names.
  - Only CatSync's own temp-file names are ever removed.
- **QUIC control requests could fail on a busy machine.** *(#17)*
  - If the server's STOP_SENDING arrived before the client closed its side,
    the request failed with `CONTROL_CHANNEL_LOST`, even though the server had
    answered it.
- **Low `--max-conns` could refuse a data connection.** *(#10)*
  - An unused pooled RPC connection held a slot for up to 10 s, so a data
    dial was refused.
- **Spurious "could not use SFTP session N … file already closed" warnings
  on Ctrl-C.** *(#14)*
  - These no longer appear. Real session failures are still reported.
- **Benchmark timing file permissions.** *(#1)*
  - A `CATSYNC_BENCH_TIMING` file that already existed kept its old
    permissions. It is now set to 0600.
- **Windows builds failed** because `errNotUnix` was declared twice.
  *(#11)*

### New

- **`catsync completion bash|zsh|fish`** prints a shell completion script
  built from the real flag set. *(#1)*
- **`--ssh-mux auto|off`** for `plan`, `copy`, `sync` and `resume`.
  *(#11)*
- **`catsync doctor`** reports whether ssh connection sharing is available.
  *(#11)*

### Documentation

- A new **Remote requirements** section in `docs/usage.md` lists every
  command CatSync runs on the remote for each transport. *(#15)*
  - The ssh transport needs GNU `find -printf` and GNU coreutils
    `touch -d @EPOCH`. BSD and macOS versions are not enough.
  - The daemon transport replaces these with RPCs.
  - A failed `touch` now names GNU `touch` in its error. The file is never
    published with a wrong time.
- The architecture guide now covers:
  - the session pool lifecycle;
  - stage overlap and the connection budget;
  - ssh connection sharing;
  - the run-state journal;
  - TLS resumption.
- Added `CONTRIBUTING.md`. *(#1)*

### Security and dependencies

- **Go toolchain 1.26.11** fixes vulnerabilities reachable from CatSync in
  `net/http`, `crypto/x509`, `crypto/tls`, `net/url`, `net/textproto`,
  `encoding/asn1` and `net`. *(#1)*
- **Dependency updates:**
  - `golang.org/x/net` v0.56.0 → v0.63.0 (fixes GO-2026-6617)
  - `golang.org/x/crypto` v0.54.0 → v0.59.0
  - `golang.org/x/sys` v0.47.0 → v0.50.0
  - `github.com/pkg/sftp` v1.13.10 → v1.13.13 *(#4)*
  - `github.com/quic-go/quic-go` v0.65.0 → v0.66.0 *(#6)*

### Development and CI

- **New CI jobs:**
  - `golangci-lint` (v2.15.0)
  - `govulncheck` (pinned to v1.10.0)
  - a coverage artifact
- **Dependabot** now updates Go modules and GitHub Actions. Actions moved to
  `checkout@v7`, `setup-go@v7`, `upload-artifact@v7` and
  `golangci-lint-action@v9`. *(#1, #9)*
- **macOS CI** installs GNU `findutils` and `coreutils`, so the ssh-transport
  end-to-end tests run there too.
- **Flaky tests fixed:** daemon resume, QUIC streams, the overlap login
  count and the pool ramp interrupt. *(#8, #19)*
- **Test helpers** honor `CATSYNC_SFTP_SERVER` for a non-default
  `sftp-server` path.

### Changes since v0.2.0 made before this cycle

- **`--transport daemon` direct boots are detached from the bootstrap SSH
  session** (`7f8c75f`).
  - After the pinned data channel is confirmed, catsyncd stops depending on
    SSH. It exits on a data-plane bye or after a bounded inactivity timeout,
    and it never becomes a permanent service.
  - A v0.2.0 server is detected, and the client keeps the SSH-bound
    lifecycle with a warning.
  - `ssh-forward` and the plain ssh transport keep their SSH-bound
    lifecycle.
- **Benchmark data and docs** were added, with real OpenSSH lifecycle
  acceptance, and the README and guides were rewritten.

### Known limitations

- Connection sharing and the background session logins are tested against
  OpenSSH 8.7 and 9.9 only. They have not been checked against Apple's
  bundled `ssh`, OpenSSH 7.x, or ProxyJump and bastion setups. If you hit
  problems, use `--ssh-mux off`, or `--jobs 1 --streams 1` to skip background
  logins.
- A security key that needs a touch for every login can still wait silently
  under `BatchMode`. CatSync times these waits out (15 s for the probes) and
  falls back to running stages one after another.
- `catsyncd` does not look in `/usr/libexec/openssh/sftp-server`, the RHEL,
  Fedora and Amazon Linux location, unless that directory is on `PATH`. Pass
  `--sftp-server` to `catsyncd`, or set `CATSYNC_SFTP_SERVER`.

## [v0.2.0] — 2026-11-22

See the [v0.2.0 release](https://github.com/dotfrankruan/CatSync/releases/tag/v0.2.0).

## [v0.1.0] — 2026-11-07

First release. See the [v0.1.0 release](https://github.com/dotfrankruan/CatSync/releases/tag/v0.1.0).

[v0.3.2]: https://github.com/dotfrankruan/CatSync/compare/v0.3.1...v0.3.2
[v0.3.1]: https://github.com/dotfrankruan/CatSync/compare/v0.3.0...v0.3.1
[v0.3.0]: https://github.com/dotfrankruan/CatSync/compare/v0.2.0...v0.3.0
[v0.2.0]: https://github.com/dotfrankruan/CatSync/compare/v0.1.0...v0.2.0
[v0.1.0]: https://github.com/dotfrankruan/CatSync/releases/tag/v0.1.0
