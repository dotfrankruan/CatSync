# CatSync usage

CatSync copies files between a local machine and a remote host over SSH in
either direction. It plans first, transfers in parallel, never overwrites an
existing destination file with `copy`, and can resume an interrupted run.

- New here? Start with [First transfer](#first-transfer).
- Looking for a flag? See [Options](#options).
- Using the optional daemon? See [Daemon transport](#daemon-transport-one-shot-catsyncd).
- Something failed? See [Troubleshooting](#troubleshooting).

## Install

```bash
brew install dotfrankruan/catsync/catsync
```

Release archives for linux/darwin on amd64/arm64 are on the
[releases page](https://github.com/dotfrankruan/CatSync/releases). From source:

```bash
make install   # catsync and catsyncd -> ~/.local/bin
```

See the [README](../README.md#-install) for archive and `go install` options.

**Runtime requirements**

| | |
| --- | --- |
| Local | `ssh`; `rsync` for updated files, mirror sync, and parallel small-file batches. |
| Remote, `--transport ssh` (default) | `sshd` with `sftp-server`, a POSIX `sh`, GNU `find` (findutils) and GNU `touch` (coreutils) first in `PATH`; `rsync` when updates, mirror sync, or parallel small-file batches are needed. |
| Remote, `--transport daemon` | `catsyncd` and `sftp-server`; `rsync` when the plan needs it. No GNU tools. |

See [Remote requirements](#remote-requirements) for every remote command and
what fails without it. Run `catsync doctor` to check the local tools; it does
not connect to the remote host.

## Remote requirements

With `--transport ssh` (the default), CatSync runs short shell commands on the
remote host through `ssh`, so the remote login shell must accept POSIX `sh`
syntax (`if [ ... ]`, `$(...)`, `${var%% *}`). With `--transport daemon`,
`catsyncd` does the same work in Go through RPCs, and the only remote shell
command is the bootstrap.

| Remote command (ssh transport) | Used for | Tool requirement | Daemon transport |
| --- | --- | --- | --- |
| `find DIR -type f -printf '%P\0%s\0%T@\0'` | Upload destination manifest: planning, verification, resume reconciliation | **GNU find** (`-printf`) | `/v1/manifest` RPC |
| `find DIR -mindepth 1 ! -type d -printf ...` or `find FILE -maxdepth 0 ! -type d -printf ...`, after `printf` | Download source discovery and source rechecks | **GNU find** (`-printf`) | `/v1/manifest` RPC |
| `find FILE -maxdepth 0 -printf 'file\0%s\0%T@\0'` | Nanosecond source identity before and after each native download | **GNU find** (`-printf`) | `/v1/stat` RPC |
| `touch -m -d @SECONDS.NANOS TEMP` | Exact mtime of each native upload, before publish | **GNU touch**. POSIX `-d` takes only an ISO 8601 date; BSD and macOS touch reject `@` | `/v1/metadata` RPC |
| `test TEMP -ef FINAL` | Resume of a native upload whose final path already exists | `-ef` is not in POSIX.1-2017, but bash, dash, zsh, and BSD `sh` and `test` support it | `/v1/samefile` RPC |
| `mkdir -p DIR...` | Parent directories of new files | POSIX | `/v1/mkdir` RPC |
| `[ -L ]`, `[ -d ]`, `[ -e ]`, `mkdir -p --` | Destination root check for directory sources | POSIX | `/v1/stat` and `/v1/mkdir` RPCs |
| `command -v sha256sum`, then `shasum`, `openssl`, `busybox` | SHA-256 tool detection for verification | POSIX | `catsyncd` hashes in Go |
| `sha256sum < F`, `shasum -a 256 -b < F`, `openssl dgst -sha256 -r < F`, or `busybox sha256sum < F` | SHA-256 verification batches, with the first tool found | Any one of these | `/v1/hash` RPC |
| `true catsync-no-prompt-probe` | BatchMode login probe before overlapping stages | POSIX | Not run |
| `ssh -s sftp` subsystem | Native transfers; `hardlink@openssh.com` for no-clobber publish of uploads | OpenSSH `sftp-server` | `catsyncd` starts `sftp-server` itself |
| `rsync --server ...`, started by the local rsync | Updated files, small-file batches, the `sync` mirror pass | `rsync`; `sync` passes `--acls --xattrs --hard-links` | `catsyncd` runs `rsync` on its exec channel |
| `'catsyncd' serve --once --listen ADDR ...` | Daemon bootstrap; the direct bootstrap wraps it in `setsid -w` when `command -v setsid` finds it | — | `catsyncd`; `setsid` (util-linux, not on macOS) is optional |
| `'catsyncd' probe --json` | `catsync daemon probe` | — | `catsyncd` |

The hardlink check is not a shell command: CatSync reads the extensions the
SFTP server advertises. `--ssh-mux` adds no remote commands; `ssh -G` and
`ssh -O exit` run locally.

### When a remote tool is missing (ssh transport)

- **No GNU find** (for example BSD or macOS `find`). The remote prints
  `find: -printf: unknown primary or operator` or similar.
  - Uploads into a destination directory that does not exist yet plan
    normally, because `find` only runs on an existing directory.
  - Uploads into an existing directory warn
    `remote manifest unavailable; planning conservatively (all files via rsync)`
    and send every file through rsync. `--backend mscp` refuses to run.
  - Verification (`--verify auto`, the default, `size`, or `sha256`) needs the
    same manifest. The files are transferred, but the run fails with
    `verification: executor: remote manifest collection failed` and every
    verified task is marked failed. Only `--verify none` completes.
  - `catsync resume` skips its reconciliation with a warning.
  - Downloads fail before any transfer with
    `remote source discovery failed`.
- **No GNU touch.** Each native upload copies all its data, then fails before
  publish. The remote's `touch: out of range or illegal time specification`
  line appears on stderr, the run ends with `N task(s) failed`, and
  `catsync status --verbose` shows the task error, which names GNU coreutils
  touch. The final path is never created, so no file is published with a wrong
  mtime. The remote temp (`.catsync-tmp-NAME-RANDOM`) and the local checkpoint
  are kept. Every resume fails the same way until GNU `touch` is first in the
  remote `PATH`; the next resume then publishes without re-sending the data.
  Files routed to rsync are not affected.
- **`test` without `-ef`.** Only matters on resume when a native upload's final
  path exists. The task fails with `remote same-inode probe`; the existing
  file is not touched.
- **No SHA-256 tool.** `--verify auto` falls back to size checks and prints a
  final warning; `--verify sha256` fails the verified tasks.
- **No `hardlink@openssh.com`.** Native files that never started move to rsync;
  started ones fail rather than publish without no-clobber.
- **No remote `rsync`.** Stages that use rsync fail with rsync's own error.
  CatSync only checks for the local `rsync` before planning.

On a macOS remote, `brew install findutils coreutils` installs the GNU tools
as `gfind` and `gtouch`. CatSync calls `find` and `touch`, so the plain-named
`libexec/gnubin` directories must come first in the `PATH` that a
non-interactive ssh command sees (for zsh, set it in `~/.zshenv`). Otherwise
use `--transport daemon`, which needs none of these tools.

CatSync does not fall back to `touch -t`: it has only whole-second precision,
so the exact-mtime contract of native uploads (and their later skip as
unchanged) would no longer hold.

## First transfer

```bash
catsync doctor
catsync plan ./data user@host:/srv/data
catsync copy ./data user@host:/srv/data
```

`plan` only inspects; it writes nothing. `copy` adds or updates files and
never deletes anything that exists only at the destination.

```bash
# exact mirror: deletes destination-only entries, after all transfer stages pass
catsync sync ./data user@host:/srv/data

# single file, remote to local
catsync copy user@host:/srv/archive.tar ./downloads
```

Remote paths must be absolute. Both operand orders are supported; exactly one
side must be remote.

## Commands

| Command | What it does |
| --- | --- |
| `catsync doctor` | Checks `ssh` and `rsync`; no secrets are printed. |
| `catsync plan SRC DEST` | Discovers, plans, and prints a summary. Transfers nothing. |
| `catsync copy SRC DEST` | Safe parallel transfer; never deletes destination data. |
| `catsync sync SRC DEST` | Optimized transfer, then a checksum-verified mirror pass. |
| `catsync resume [RUN_ID]` | Resumes the named or latest resumable run. |
| `catsync status [RUN_ID]` | Prints run state without changing it. |
| `catsync version` | Prints the version. |
| `catsync completion bash\|zsh\|fish` | Prints a shell completion script. |

### `plan`

Prints per-backend counts, skipped/unsupported entries, logical source bytes,
and whether an interrupted run would be resumed. Exit is nonzero for unsafe
forced-backend combinations.

### `copy`

The default safe choice:

```bash
catsync copy ./photos user@host:/srv/photos
catsync copy user@host:/srv/photos ./photos
```

### `sync`

`sync` is the only mode that can delete or replace destination entries. It runs
the optimized stages first and performs archive reconciliation with
`--delete-delay` only if every stage succeeded.

### `resume`

```bash
catsync resume                         # latest resumable run
catsync resume RUN_ID                  # explicit run
catsync resume --streams 16 RUN_ID     # parallelism can change
```

`resume` revalidates the source, reuses checkpoints and rsync partial files,
and rejects changed source files rather than silently copying them.

### `status`

```bash
catsync status
catsync status RUN_ID --verbose
```

Run state lives under `--state-dir` (default:
`$XDG_STATE_HOME/catsync` or `~/.local/state/catsync`).

### Shell completion

```bash
source <(catsync completion bash)
catsync completion zsh > "${fpath[1]}/_catsync"
catsync completion fish > ~/.config/fish/completions/catsync.fish
```

Completions list commands and flags, generated from the real flag set.

## Paths and sources

- Upload: `[user@]host:/absolute/path LOCAL`
- Download: `LOCAL [user@]host:/absolute/path`
- Relative remote paths and `~` are rejected.
- Bracketed IPv6 literals are accepted.
- Remote-to-remote and local-to-local transfers are rejected.
- A single regular-file source is a point-to-point transfer and keeps its
  base name at the destination directory.

## Options

| Flag | Default | Meaning |
| --- | --- | --- |
| `--transport ssh\|daemon` | `ssh` | Remote data transport. `resume` inherits the recorded value. |
| `--backend` | `auto` | `auto`, `fpsync`, `mscp`, `sftp`, or `rsync`. |
| `--verify` | `auto` | `auto`, `none`, `size`, or `sha256`. |
| `--dry-run` | off | Transfer nothing; `sync` also previews deletions. |
| `--jobs N` | 4 | Concurrent files/batches; capped at 64. |
| `--streams N` | 4 | SFTP sessions per large file (from a shared pool); capped at 64. |
| `--large-threshold SIZE` | `512MiB` | Size at or above which a file is “large”. |
| `--port N` | ssh config | Explicit SSH port; persisted for resume. |
| `--ipv6` | off | Restrict SSH/SFTP/rsync to IPv6. |
| `--ssh-mux auto\|off` | `auto` | Share one SSH connection for short remote commands; see [SSH connection sharing](#ssh-connection-sharing). Not recorded; `resume` accepts it too. |
| `--on-auth-failure` | `fail` | `fail` or `retry` after an authentication rejection. |
| `--fresh` | off | Start a new run instead of resuming the matching one. |
| `--state-dir DIR` | XDG state | Run-state directory. |
| `--progress` | `auto` | `auto`, `always`, or `never`. |
| `--quiet` / `--verbose` | off | Output control. |
| `--transport daemon` flags | — | See [Daemon transport](#daemon-transport-one-shot-catsyncd). |

Options can appear before, between, or after operands. `--` ends option parsing.
Raw `--delete` is rejected; choose `copy` or `sync` explicitly.

**Parallelism.** `--jobs` bounds concurrent files/batches; `--streams` bounds
SFTP sessions for one large file. Both default to 4 and are capped at 64.

**Stages at the same time.** New small files (rsync batches, or native SFTP
without rsync) and new large files (native multistream) are copied at the same
time, so a run takes about as long as its longest stage instead of the sum.
This happens automatically when no connection can prompt: always with
`--transport daemon`, and over SSH when a `ssh -o BatchMode=yes host true`
check succeeds (agent, unencrypted key, certificate). The check logs in like
the data streams: with `--ssh-mux auto` it carries the same
`-o ControlMaster=no -o ControlPath=none`, so CatSync's own master (which
authenticated before planning) cannot make it pass for a password-only login.
While stages overlap, every ssh CatSync starts uses BatchMode, and rsync
batches plus SFTP sessions share `min(--jobs × --streams, 64)` connections
(16 with the defaults); each stage keeps its own `--jobs` limit. At most 4
logins are in progress at once across the whole run (rsync batches, SFTP
sessions, and the short ssh commands that connect directly; a short command
that runs on CatSync's master is no login; over daemon TCP, at most half of
catsyncd's `--max-pending-handshakes`, and never more than 4), so the overlap
stays below sshd's default `MaxStartups` of 10; an rsync batch whose connection the
server closed before it logged in is started again, up to twice. If the check
fails, or has not finished after 15 seconds (usually a security key waiting
for a touch, which BatchMode does not stop), the stages run one after another
as before and the output says so. Existing files (the conservative rsync
stage), `sync`'s deleting mirror pass, and verification always run after the
new-file stages. A run never ends `completed` while a planned file is still
untransferred: it fails with the file names instead, and `catsync resume`
transfers them.

The native stage dials its SFTP sessions once and shares them across files:
at most `min(large files, --jobs) × --streams` sessions, capped at 64. A plan
that asks for more (for example `--jobs 8 --streams 16`) prints one warning
naming the cap and proceeds. Each file gets up to `--streams` sessions of its
own; files share a session only when the files running at once ask for more
sessions than the pool has. Copying starts after the first session (plus one
BatchMode check, below) is up; the remaining sessions are added to running
files while data flows, so a small file may finish before all of them exist.

**Passwords, passphrases, PINs, and security keys.** For the SFTP sessions of
a native stage, CatSync guarantees:

- The first session is opened exactly like a normal `ssh` and may prompt. It
  alone answers the server capability check, so a stage that falls back to
  rsync costs one SFTP login.
- Before the first file starts, a second session is opened with
  `-o BatchMode=yes` and the same `--ssh-mux` opt-out as every data stream.
  If it logs in (agent, unencrypted key, certificate, or a `ControlMaster` of
  your own from `ssh_config`), the other sessions are opened in the
  background with BatchMode while files copy; ssh then fails instead of
  asking for a password,
  passphrase, or host-key confirmation. Up to 4 of these background logins
  run at the same time (below sshd's default `MaxStartups` of 10
  unauthenticated connections). The daemon transport, which never prompts,
  also opens up to 4 at once; over TCP at most half of catsyncd's
  `--max-pending-handshakes`, because the server closes a connection that
  finds every handshake slot taken. If the check fails, or has not finished
  after 5 seconds plus twice the first login's time, CatSync prints a note
  and opens all remaining sessions up front, one at a time, before any file
  starts. ssh may prompt for each of them.
- A login that may prompt never runs at the same time as another SFTP login
  of the stage: the first session, the BatchMode check, and every up-front
  session are opened one at a time. Only BatchMode logins, which cannot
  prompt, run concurrently.

Not covered by that guarantee:

- Short per-file ssh commands: setting the exact mtime of an upload
  (`touch`) and the file identity checks (`test -ef`, `find`) start one `ssh`
  for each file, concurrently across `--jobs`, without BatchMode (except
  while stages overlap, below). With `--ssh-mux auto` they run through
  CatSync's private master (see
  [SSH connection sharing](#ssh-connection-sharing)), which authenticated
  once before the transfer, so they make no login and cannot prompt. They
  log in on their own, and can each prompt while progress is drawn, when
  there is no master: `--ssh-mux off`, Windows, a master that failed to
  start, or one that stopped or refused sessions during the run. Use an
  agent to avoid that.
- Security keys (FIDO). Under BatchMode OpenSSH still waits for a touch, and
  it never prints "Confirm user presence" for CatSync's sessions in any mode,
  because their stderr is not a terminal (with a display it shows
  ssh-askpass instead). The deadline above bounds that silent wait. A key
  that requires a PIN and is loaded from a file (not an agent) can still ask
  for the PIN on the terminal under BatchMode.

With a key that needs a touch for every login, use a `ControlMaster` of your
own (a `ControlPath` in `ssh_config`; every data stream then shares its one
connection), or run with `--jobs 1 --streams 1`: every native stage then
holds exactly one SFTP session, so there is no BatchMode check and no
background login (the per-file commands above use CatSync's master, or log
in separately when there is none). `--streams 1` alone is not
enough when `--jobs` is above 1, because small-file and download stages open
one session per concurrent file.

A password-only account sees one failed BatchMode login in the server log
for each native stage that copies files, and again for each
`--on-auth-failure retry` attempt.

When the new-file stages overlap ("Stages at the same time" above), the
BatchMode check already ran once for the whole run, so none of the steps
above can prompt: every SFTP session of every pool, the first included, is
opened with `-o BatchMode=yes`, there is no per-stage BatchMode check,
there are no up-front (prompting) sessions, and the per-file `touch`/`test
-ef`/`find` commands use BatchMode too. A server that refuses BatchMode SFTP
logins then fails the stage (with `--on-auth-failure retry`, the stage is
retried on its own after the others finished, and may prompt then). The
first session has the same BatchMode deadline as the others (15 seconds);
a stage whose BatchMode login timed out, for example on a security key
waiting for a touch, is run again on its own after the others finished,
where ssh may ask for input. Each SFTP login also waits for a free slot in
the run's connection budget and in the run-wide login limit before it
starts.

### SSH connection sharing

Besides its data streams, the SSH transport runs many short `ssh host command`
processes: the remote manifest, `mkdir -p`, the destination-root check, the
exact-mtime `touch`, the `test a -ef b` publish probe, the remote source
identity query, and the remote SHA-256 batches. Without sharing, each one does
its own TCP connect, key exchange, and authentication, and may prompt again for
a password, passphrase, or hardware-key PIN.

With `--ssh-mux auto` (the default on Linux and macOS), `copy`, `sync`, and
`resume` first run `ssh [-6] [-p N] -G [user@]host`, which prints the effective
`ssh_config` without connecting. Then, unless your configuration already shares
connections for the host (see below), they start one private OpenSSH master
before planning:

```text
ssh [-6] [-p N] -o ControlMaster=yes -o ControlPath=/tmp/catsync-XXXX/m \
    -o ControlPersist=60 -o ServerAliveInterval=15 -o ServerAliveCountMax=3 \
    [-o ConnectTimeout=30] -N -f [user@]host
```

- **One authentication, before progress output.** The master authenticates in
  the foreground and runs no remote command, so its prompts appear before the
  progress display starts.
- **Short commands reuse it.** They run with
  `-o ControlMaster=no -o ControlPath=/tmp/catsync-XXXX/m` and never become a
  master themselves. At most two use the master at the same time; the others
  wait for a slot. Each one is a session on the master's single connection,
  and sshd's `MaxSessions` (default 10, often 2 on hardened servers) limits
  sessions per connection.
- **When the master cannot serve a command, it connects directly.** This
  happens if the master failed to start, exited, or died, or if the server
  refuses a session. A direct connection authenticates on its own and **may
  prompt during progress** (passwords, passphrases without an agent, hardware
  keys, MFA), except while transfer stages overlap: then every command
  carries `-o BatchMode=yes`, its direct connection included, and fails
  instead of prompting, and only direct connections count toward the run's
  login limit. CatSync handles the cases like this:
  - A refused session ("Session open refused by peer") lowers the limit of
    concurrent shared commands by one. A refusal when that limit is already
    one stops sharing for the rest of the run.
  - A master that has gone away stops sharing for the rest of the run, with
    one warning. Later commands connect directly right away instead of trying
    the socket first.
  - A shared command that fails before running remotely (ssh exit 255, no
    output except mux messages) is run once more over a direct connection.
    Every short command is safe to repeat: `touch -m -d @T` sets an absolute
    time, `mkdir -p` is idempotent, and the rest only read.
  - OpenSSH's own mux messages are removed from the command's stderr, so error
    messages show the real cause.
- **Data streams never use it.** SFTP sessions and rsync's `-e ssh` transport
  run with `-o ControlMaster=no -o ControlPath=none`. One multiplexed TCP
  connection would give every stream one congestion window and one set of SSH
  channel windows, which defeats `--streams` and `--jobs`.
- **Bounded start.** `ConnectTimeout=30` is added to the master only, and only
  when `ssh -G` reports no `ConnectTimeout` of yours. It bounds the TCP connect
  and the SSH banner exchange, not authentication, so a password prompt is
  never cut short.
- **Failure is not fatal.** If `ssh -G` fails (not OpenSSH, or a broken
  `ssh_config`), or the master cannot start (unreachable host, rejected
  authentication), CatSync prints one warning and runs without sharing.

**Lifetime.** The socket lives in a fresh 0700 directory under `/tmp` (short
enough for the 104-byte Unix socket limit on macOS). At the end of the run, on
success, failure, Ctrl-C, SIGTERM, or SIGHUP (a closed terminal or SSH session),
CatSync sends `ssh -O exit` and removes the directory. A second signal during
that cleanup runs `ssh -O exit` once more, bounded to 2 seconds, removes the
directory, and then ends CatSync with that signal.

OpenSSH's `ControlPersist` timer runs only while no client is connected. While
the run lasts, CatSync connects to the socket every 20 seconds (locally; nothing
crosses the network), which keeps the master up through long data stages
without any short command. If CatSync is killed with SIGKILL, these probes stop
and the master exits by itself at most 60 seconds later. The directory it leaves
is removed by the next CatSync run that starts a master.

**Interaction with your ssh_config.**

- If `ssh -G` shows a `ControlPath` for the host, you already share
  connections, often because each authentication costs an MFA prompt, a
  hardware-key touch, or a bastion hop. CatSync then keeps your setup exactly:
  it starts no private master and adds no `ControlMaster`/`ControlPath` option
  to any command, including data streams. It prints one notice before the
  transfer. All parallel data streams then share your master's single TCP
  connection, which limits throughput. For separate data connections, disable
  `ControlMaster` for that host (for example with a separate `Host` alias).
- Otherwise CatSync's command-line `-o` options apply to its own processes
  only. `ssh -G` never connects, but it does run `Match exec` commands from
  your configuration, as every `ssh` invocation does.

`--ssh-mux off` adds no `ControlMaster` or `ControlPath` option anywhere and
skips `ssh -G`; your `ssh_config` decides everything, as in releases before
this option. `catsync doctor` reports whether sharing is available. On Windows,
whose OpenSSH has no `ControlMaster`, CatSync never adds these options. A dry
run (`sync --dry-run`) and `plan` never start a master.

**Security of the shared socket.** While the master runs, any process running
as your user, and root, can open sessions or port forwards through the
authenticated connection without your key passphrase, hardware-key touch, or
MFA. This is the same exposure as an `ssh-agent` socket, which a same-user
process can use to authenticate as you for as long as the agent runs, and as
any `ControlMaster` you configure yourself. Other users cannot reach the socket:
its directory is a fresh 0700 directory that CatSync checks for owner, mode,
and type. CatSync keeps the window short: the run itself, plus at most 60
seconds after SIGKILL. The master also holds any `LocalForward` or
`DynamicForward` from your `ssh_config` for the length of the run. If this
matters for a host, use `--ssh-mux off`.

The daemon transport (`--transport daemon`) starts no master: its short
operations are RPCs on the authenticated data channel, and its single
bootstrap `ssh` is unchanged. Sharing that bootstrap would gain nothing,
and it could keep an `ssh-forward` tunnel or the detached handoff tied to a
master that outlives the session.

## Transport modes

| Mode | Selection | Data path | SSH after handoff |
| --- | --- | --- | --- |
| SSH | default | one SSH/SFTP connection per stream, shared across files; short commands share one master | N/A |
| Daemon direct TCP | `--transport daemon` | pinned mTLS TCP | Can exit |
| Daemon direct QUIC | `... --daemon-transport quic` | pinned QUIC TLS 1.3 | Can exit; experimental |
| Daemon SSH-forward | `... --daemon-bootstrap ssh-forward` | mTLS inside SSH tunnel | Required |

### Daemon transport (one-shot `catsyncd`)

The daemon transport replaces one SSH channel per data stream with a remote
one-shot agent. It is opt-in and requires `catsyncd` on the remote host:

```bash
catsync copy --transport daemon ./data user@host:/srv/data
catsync copy --transport daemon --daemon-transport quic ./data user@host:/srv/data
```

The flow:

1. One SSH bootstrap session starts `catsyncd serve --once`.
2. Both sides generate in-memory P-256 identities and pin the exact peer
   certificate.
3. Data uses pinned mutual TLS 1.3 (TCP) or pinned QUIC TLS 1.3 (no 0-RTT).
4. For direct TCP/QUIC, the authenticated data-control channel takes over:
   the bootstrap SSH exits, data heartbeats and the final authenticated bye own
   the session, and the one-shot worker exits when the run ends.
5. If the client dies, the worker exits after the bounded data-control
   heartbeat timeout. It never becomes a permanent service.

SSH-forward keeps the data path inside the SSH tunnel, so that mode remains
SSH-dependent. Legacy SSH is unchanged. If the direct data connection is lost,
the run fails safely and can be resumed; CatSync does not re-authenticate a
**new** direct session without SSH.

#### Daemon options

| Flag | Default | Meaning |
| --- | --- | --- |
| `--daemon-port N` | 43411 | TCP/UDP data port; `0` asks for an ephemeral port. |
| `--daemon-transport tcp\|quic` | `tcp` | QUIC is experimental, one UDP connection, no 0-RTT. |
| `--daemon-bootstrap direct\|ssh-forward` | `direct` | Direct detaches after handoff; ssh-forward stays tunnel-bound. |
| `--remote-catsyncd PATH` | `catsyncd` | Remote executable; CatSync never installs it. |
| `--daemon-listen ADDR` | `:43411` | Passed to `catsyncd serve --listen`. |
| `--daemon-addr HOST:PORT` | — | Override the data address (advanced proxy/NAT cases). |
| `--quic-qlog PATH` | — | Local QUIC qlog, mode 0600. |
| `--remote-quic-qlog PATH` | — | Remote QUIC qlog path, absolute. |

Remote prerequisites: `catsyncd`, `sftp-server`, and `rsync` when the plan needs
it. Direct handoff additionally needs `setsid`; without it the client warns and
keeps the SSH-bound lifecycle. A direct run expands an ssh_config host alias to
the effective `HostName` with `ssh -G` before dialing data; `--daemon-addr`
overrides the address. Run `catsync daemon probe USER@HOST` for a read-only
capability report.

#### Security

- The listener binds only after the client certificate is verified and pinned.
- TLS requires 1.3, mutual auth, the pinned leaf, and a known ALPN.
- Handoff is accepted only over the authenticated data channel and only with
  the matching bootstrap session id.
- `exec` runs only the fixed `rsync` with a strictly validated `--server`
  argument vector.
- Identities, keys, and nonces are memory-only for one run.
- QUIC failure never silently switches transports. The error names the TCP and
  SSH alternatives explicitly.

Non-UTF-8 filenames are not representable in the daemon protocol; use
`--transport ssh` for trees containing them.

## Backend selection

`auto` assigns every regular file exactly one owner:

| Source / destination state | Backend |
| --- | --- |
| Same size and mtime | skipped (hint only; verification is the real gate) |
| New file below threshold | parallel `rsync` batches (`fpsync` compatibility name) |
| New file at/above threshold | native multistream (`mscp` compatibility name) |
| Existing or unknown destination state | `rsync` |
| Symlink, special file, scan error | `unsupported`, recorded distinctly |
| No rsync available | new files use native single-file SFTP (`sftp`) |

Forced backends must preserve the safety policy. For example, `--backend mscp`
refuses a file that already exists at the destination.

`copy` never follows symlinks or writes special files. A successful `sync`
pass delegates tree-level entries to its final rsync mirror; a failed mirror
never claims to be exact.

## Verification

| Mode | Gate |
| --- | --- |
| `none` | Backend exits zero and the source is unchanged. |
| `size` | Receiving-side size matches for every transferred file. |
| `auto` (default) | Size, then SHA-256 when a remote hashing tool is available. |
| `sha256` | Size and SHA-256, or fail if the remote cannot hash. |

`auto` falls back to size-only with a prominent warning **after** completion
when no SHA-256 utility exists. Size is not content proof. CatSync never
downloads a remote file just to hash it locally.

## Interruptions and resume

Ctrl-C, a dropped connection, or a failed stage leaves a resumable run.
Already durable bytes stay on disk; the next identical command resumes it.

Ctrl-C during planning (while the source or destination is scanned, before
any transfer starts) records no run: the command exits with status 1 and
reports `planning interrupted; no run was recorded`, and the next identical
command plans from scratch. An interrupted scan is never mistaken for
unavailable destination metadata, so it never selects the all-rsync
conservative plan. A scan that really fails (for example, no GNU `find` on
the remote host) still plans conservatively, as before.

- **Automatic:** rerun the same `copy`/`sync` command.
- **Explicit:** `catsync resume [RUN_ID]`.
- **Start over:** `--fresh`.

A destination lock is an OS advisory `flock`, not the existence of a lock file.
`kill -9` and power loss release it automatically. Lock files may remain; do
not delete them to “clear” a lock. State is not shareable across hosts, and
all clients sharing a state directory must be upgraded together.

## Authentication

CatSync delegates SSH to the system `ssh`: `~/.ssh/config`, agent,
`known_hosts`, `ProxyJump`, hardware keys, and `SSH_AUTH_SOCK` all work as
usual. It does not add `-i`, set `IdentitiesOnly`, parse keys, or require a
certificate file.

For a short-lived certificate in an agent:

```bash
step ssh login your-name
catsync copy ./data user@host:/srv/data
```

If credentials expire mid-run, the default fails with a resumable run. Use
`--on-auth-failure retry` to pause, renew credentials, and retry the stage on a
terminal. When stages run at the same time, the question waits until all of
them have stopped and is asked once; the failed stages are then retried one at
a time:

```bash
catsync copy --on-auth-failure retry ./data user@host:/srv/data
```

CatSync never invokes `step`, never refreshes certificates itself, and never
bypasses SSH authentication.

## Troubleshooting

| Symptom | Fix |
| --- | --- |
| `Permission denied` after a while | Expired credentials. Re-authenticate and resume, or use `--on-auth-failure retry`. |
| `--jobs`/`--streams` seem ignored | `--streams` parallelizes one file; `--jobs` parallelizes files. Both cap at 64, and the native stage shares at most 64 SFTP sessions in total. Small files can finish before every session is up. |
| `could not add SFTP session N ... continuing with fewer sessions` | A later session failed (server `MaxStartups`/`MaxSessions`, a BatchMode login was refused, or it timed out waiting, for example for a security-key touch). The transfer continues on the sessions it has. |
| `ssh could not log in without input ...; opening the other N SFTP session(s) now` | The BatchMode check failed, so the remaining sessions are opened before any file starts; answer each prompt. Use an agent or a `ControlMaster` of your own to skip them. |
| Large file planned for rsync | Native multistream handles new files only. Existing/unknown destinations use rsync. |
| `rsync: unrecognized option '--acls'` on macOS | System rsync is openrsync. Install GNU rsync and put it first in `PATH`. |
| `sync` refuses to delete | Reconciliation only starts after every transfer stage succeeds. |
| `stages: ssh may need interactive input (BatchMode probe failed); running transfer stages one after another` | SSH needs a password, passphrase, PIN, or host-key confirmation, so small and large files are copied one stage after the other. Load the key into an agent (or accept the host key once) to let them overlap. CatSync's own master does not count: data streams do not use it. |
| `stages: ssh did not finish a BatchMode login within 15s ...; running transfer stages one after another` | Most likely a security key waiting for a touch (BatchMode does not stop that wait), or a very slow host. The stages run one after another, where ssh can ask. Use an agent or a `ControlMaster` of your own to let them overlap. |
| `... task(s) were never transferred by any stage ...; run 'catsync resume'` | Some planned files were handed to a stage after it had run. The run failed instead of reporting completion; `catsync resume` transfers them. |
| `parallel-rsync: the connection was closed before rsync logged in ...; starting the batch again` | The server dropped a login (for example sshd `MaxStartups`). The batch is retried up to twice; raise `MaxStartups` or lower `--jobs` if it keeps happening. |
| `corrupt run state ... unknown field "transport"` | An older `catsync` in `PATH` is reading newer state. Check `command -v catsync` / `catsync version`; upgrade all clients sharing the state dir. |
| `find: -printf: unknown primary or operator` (or similar) | The remote `find` is not GNU find, for example on macOS or BSD. Put GNU findutils first in the remote `PATH`, or use `--transport daemon`. See [Remote requirements](#when-a-remote-tool-is-missing-ssh-transport). |
| `touch: out of range or illegal time specification`, then `set temp mtime: ... needs GNU coreutils touch` in `catsync status --verbose` | The remote `touch` rejects `-d @EPOCH` (BSD or macOS). The file is not published. Put GNU coreutils `touch` first in the remote `PATH`, then `catsync resume`; the copied data is not sent again. |
| `sshd` or `sftp-server` missing | Fix the remote OpenSSH setup; CatSync never installs system tools. |
| Daemon handoff did not detach | Remote lacks `setsid`, or the server is older. The warning explains the fallback. |

## Known limitations

- The source is not snapshotted. A file changed between checks fails its task,
  but a consistent copy of a mutating tree is not promised.
- `copy` does not transfer symlinks, special files, or scan errors. `sync` may
  delegate them to its final rsync pass.
- Native multistream is for new files only. Modified large files fall back to
  rsync. Remote-to-remote copies are not supported.
- Progress totals are logical write bytes, not exact network bytes; ETA/ETD are
  estimates.
- Default verification can fall back to size-only when the remote has no
  hashing utility. Use `--verify sha256` to make that fatal.
- The ssh transport needs a POSIX shell, GNU findutils, and GNU coreutils
  `touch` on the remote host. A failed upload destination manifest can fall
  back to rsync, but verification then fails; remote source discovery for
  downloads fails closed. See [Remote requirements](#remote-requirements).
- QUIC on the public path can still hit the known quic-go decryption/idle
  timeout issue. Keep TCP or SSH if this matters.

## Advanced: program overrides

For diagnostics and tests only:

| Variable | Scope |
| --- | --- |
| `CATSYNC_SSH` | Every SSH invocation, including rsync’s `-e` transport. One whitespace-free token. |
| `CATSYNC_RSYNC` | Every rsync process CatSync starts. |

Values are never printed. `CATSYNC_FPSYNC`, `CATSYNC_FPART`, and
`CATSYNC_MSCP` no longer exist.

## Advanced: security invariants

- All subprocesses use argument arrays; no local shell parses command lines.
- File lists use NUL-delimited stdin.
- Remote paths in shell snippets are single-quote escaped.
- SSH host-key checking is never disabled.
- No destination path has two writers: one owner per path, stages that run at
  the same time own disjoint new files, and small-file batches are disjoint.
- `copy` never deletes; `sync` deletion is delayed until after successful
  transfer and checksum reconciliation.
- CatSync never reads or prints credentials or private keys.
- The SSH connection-sharing socket is reachable only by your user (and root)
  and only while the run lasts, plus at most 60 seconds after SIGKILL; see
  [SSH connection sharing](#ssh-connection-sharing).
