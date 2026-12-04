# CatSync architecture

CatSync is a local orchestrator. It discovers a source tree, plans one backend
per path, runs the transfer stages with bounded parallelism (the stages that
write new files at the same time when no connection can prompt), and verifies
the result. The default transport uses only the system `ssh` and
`rsync`; the optional daemon transport replaces the remote data path with a
one-shot `catsyncd` and pinned mutual TLS.

- **One owner per path.** Backends are immutable for a run, so two programs
  never write the same destination file.
- **Stages never share a path.** The stages that only create new files
  (native-small, parallel-rsync, native-large) may run at the same time; the
  conservative rsync stage, which also sets directory attributes, runs after
  them, and the deleting mirror pass and verification run last.
- **State is crash-aware.** Run state is atomic; native chunks are checkpointed
  after durability; destination locks are kernel advisory locks.
- **Copy is safe by default.** Only `sync` can delete, and only after every
  optimized transfer stage succeeded.

## Components

| Component | Responsibility |
| --- | --- |
| `internal/planner` | Classifies every source path and chooses one backend. |
| `internal/partition` | Packs small files into deterministic disjoint batches. |
| `internal/backend/multistream` | Native SFTP range copier with checkpoints and no-clobber publish. |
| `internal/backend/rsync` | Small-file batches, conservative updates, and mirror reconciliation. |
| `internal/executor` | Runs stages, tracks progress, resume, and verification. |
| `internal/state` | Atomic run/task persistence and advisory destination locks. |
| `internal/daemon` | Optional bootstrap, pinned TLS/QUIC data plane, RPC/SFTP/EXEC. |
| `internal/sshmux` | Per-run private OpenSSH multiplexing master for short ssh commands (Unix). |

## Planning and ownership

| Source / destination state | Auto backend |
| --- | --- |
| Unchanged size + mtime | skip (planning hint only) |
| New file below `--large-threshold` | native parallel-rsync batches |
| New file at/above threshold | native multistream |
| Existing / unknown destination | `rsync` |
| Symlink, special file, scan error | `unsupported` |

Size and mtime are hints, not content proof. Verification is a separate gate.
`--backend` can force a backend only when it can preserve the safety rules;
otherwise planning fails.

### Single-file sources

A single-file source is normalized to a point-to-point transfer. The file keeps
its base name at the destination; the rest of the pipeline still uses the
directory-root model.

## Execution pipeline

1. **Discover** local files with a bounded walk, or a remote with one
   NUL-delimited GNU-find manifest.
2. **Collect metadata** for the receiving side.
3. **Persist the plan** and original working directory.
4. **New-file stages**, at the same time when allowed (see
   [Stage overlap](#stage-overlap)):
   - **native-small:** native SFTP for new small files when rsync is missing;
   - **parallel-rsync:** deterministic disjoint batches, safe parent
     creation, then up to `--jobs` concurrent rsync processes;
   - **native-large:** native multistream for new large files.
5. **Conservative stage:** rsync for existing/uncertain files and for large
   files native-large handed over.
6. **Mirror stage** (`sync` only, and only when every earlier stage
   succeeded): full-tree archive reconciliation with delayed deletion.
7. **Verify** by size and optionally SHA-256, then save terminal state.

Stages 4–5 do not delete. A failed stage is recorded and the other stages
still run; only cancellation stops the run. If remote metadata collection fails, auto mode routes
regular files to rsync. A failed upload destination manifest can fall back to
rsync; a failed remote source manifest for a download fails closed.

### Stage overlap

The planner gives every path exactly one owner, so stages never write the same
file. The ordering rules are about everything else they share:

| Stage | Runs | Why |
| --- | --- | --- |
| native-small | with the other new-file stages | Creates new files only; its parents come from its own `mkdir -p`. |
| parallel-rsync | with the other new-file stages, after native-small's routing decision | Uses `--no-implied-dirs`, so it creates files without touching directory attributes. native-small hands never-started files to it when the server lacks `hardlink@openssh.com`, so it waits for that decision (one hardlink probe). |
| native-large | with the other new-file stages | Creates new files only. |
| rsync (conservative) | after all three | It receives the large files native-large reroutes, and for uploads it creates implied parent directories and sets their mode and mtime, which could make a directory read-only under a running native write or be undone by one. Running it last keeps the final directory state the same as before. |
| mirror-reconcile | after every transfer stage, `sync` only, only if none failed | The only stage that deletes; its full archive pass also repairs directory times. |
| verification | last | Checks what the transfer stages wrote. |

Directory mtimes: new-file stages that write into the same directory change
its mtime in whatever order they finish. `copy` never promised directory times
(only the conservative stage's implied directories get them, and it still runs
last); `sync`'s final archive pass sets every directory's time.

**Prompt-safety rule.** The new-file stages overlap only when nothing they
start can ask for input:

- The daemon transport never prompts (rsync goes through the local rsh agent,
  SFTP and metadata over the data connection).
- On the SSH transport, CatSync first runs one `ssh -o BatchMode=yes host true`
  probe, bounded at 15 s. It logs in the way the data streams do: with
  `--ssh-mux auto` it carries their `-o ControlMaster=no -o ControlPath=none`
  opt-out, so the run's private master (see [SSH connections](#ssh-connections)),
  which started in the foreground in `ensureRemote` before planning, cannot
  make it pass while the streams would still need to authenticate; when
  `ssh_config` has its own `ControlPath` (effective mode `off`), it uses that
  master exactly like the streams. The deadline matters because BatchMode does not stop ssh from waiting, silently,
  for a security key that needs a touch, so a probe that has not finished by
  then counts as "may prompt" and the stages run one after another with a
  message that names the likely cause. If it succeeds, every ssh started while the stages overlap (rsync's
  `-e` transport, every SFTP session including a pool's first, the
  `mkdir`/manifest helpers, and the per-file `touch`/`test -ef`/`find`
  commands) carries `-o BatchMode=yes`, so a credential that
  expires mid-run makes a connection fail instead of prompting. The helpers
  still run through the master; BatchMode is part of their argv, so it also
  applies when `sshmux.Master.Run` retries one over a direct connection or
  OpenSSH falls back to one by itself. If the probe
  fails, the stages run one after another exactly as before, and the
  [SFTP session lifecycle](#sftp-session-lifecycle) rules apply. A pool of
  an overlapping stage is in background mode from its first dial, so it has
  no per-pool probe and can never select the eager (prompting) ramp: `Warm`,
  which every native stage runs after routing and before its files start,
  only waits for the first session there, and a server that rejects
  BatchMode fails the stage instead of making it prompt. That first session
  has the same BatchMode deadline as the pool's other BatchMode dials (15 s,
  as there is no earlier dial to scale from); a stage whose BatchMode login
  timed out is run again on its own after the overlapping stages returned,
  where ssh may ask for input.
- `--on-auth-failure retry` never prompts while stages overlap. A stage that
  fails authentication is retried after every overlapping stage returned:
  one prompt covers all failed stages, which then rerun one at a time with
  the sequential connection behavior.
- After those reruns, every later stage of the group that returned without
  error but has pending tasks again runs once more, in order, until nothing
  is pending or a pass makes no progress: a retried native-small that finds
  no `hardlink@openssh.com` hands its files to parallel-rsync after
  parallel-rsync ran.
- The probe cannot see two weaker cases: a key added with `ssh-add -c`
  asks for confirmation through the agent's askpass for every login (then
  once per overlapping login), and a probe that used the user's own
  ControlMaster connection (a `ControlPath` in `ssh_config`) proves nothing
  once its `ControlPersist` expires (later logins then fail under BatchMode,
  the fail-closed case, and go through the retry above). CatSync's private
  master never serves the probe or a data stream.

**Completion guard.** A run is completed only when every planned task ended
completed, skipped, or unsupported. A task still pending or running after
every stage (work that no stage took) fails the run with the count and the
paths, exit status 1; the run stays resumable and the next resume transfers
the files. Dry runs complete without transferring and never reach the
guard.

The probe runs only when at least two new-file stages have work.

**Connection budget.** While the stages overlap, the rsync processes of
parallel-rsync and the SFTP sessions of both native pools share one budget of
`min(--jobs × --streams, 64)` connections. That is the number `--jobs ×
--streams` has always described as the run's connection estimate, and no
single stage needs more on its own, so a stage that runs alone is never
throttled. parallel-rsync reserves its batch slots (at most `--jobs`, leaving
at least one for each native pool) before any stage starts, and returns slots
as its last batches finish. Each native stage with work reserves one slot for
its pool's first session, so the other pool's concurrent background dials
cannot take it (native-small's routing decision, which parallel-rsync waits
for, needs that session). Every other SFTP dial, including the up to
`DialConcurrency` concurrent background dials of each pool, waits for a free
slot before its process starts and holds it until the session (or the failed
dial) has been reaped, so the pools ramp up into whatever the batches leave
and grow as they finish. Each stage keeps its own `--jobs` limit. Short
helper calls (`mkdir`, manifest, the probe, the per-file `touch`/`test
-ef`/`find`) are not counted, as before. When native-small may reroute files
to parallel-rsync (an upload in auto mode with rsync installed) and
parallel-rsync has no planned work, one slot is still kept for it until
native-small's routing is decided, so rerouted files start at once instead of
waiting for native-large's pool, which gives slots back only when it ends.

**Login limit.** The budget counts connections, not logins in progress, and
servers drop connections when too many are still logging in (sshd's
`MaxStartups`, 10 by default over all clients; the daemon's TCP handshake
slots). While stages overlap, one run-wide limit covers every login the group
starts: both pools' dials (`SFTPConfig.Handshake`), the `mkdir`/manifest and
per-file helpers that log in, and the rsync batches. A helper served as a
session on the run's live ssh master makes no login and takes no slot
(`sshmux.Master.RunGated` gates only the direct attempts: no master, a master
given up, or the direct retry after a mux failure); without a master every
helper takes one. Two direct logins happen inside a mux attempt, where CatSync
cannot gate them: OpenSSH's own fallback when the server refuses a mux session
(`MaxSessions`), and when the master died and its socket refuses connections.
Each gives the master up or lowers its cap, so a run has at most a few of
these, at most two at a time, and they carry BatchMode too. The limit is 4
over ssh (what one pool dialed on its own before, leaving 6 of the default 10
for other clients) and, over the daemon transport, the bound one pool used
before: `min(4, MaxPendingHandshake/2)` over TCP, 4 over QUIC. Over TCP every
handshake the group starts goes through it (pool dials, exec channels, and
the control RPCs of the helpers), and with RPC keep-alive most of those RPCs
reuse the idle connection and make no handshake at all, so the group stays at
or below half the server's handshake slots, leaving the rest for the
heartbeat and other clients. rsync's own ssh login cannot be
observed, so a batch counts as logging in from just before rsync starts
until its first progress output (which needs the remote side to be running),
its exit, or 3 s, whichever comes first. A batch whose connection closed
before the remote side sent a byte (rsync exit 255, "0 bytes received so
far", not an authentication failure) is started again up to twice, after
0.5 s and 1 s: with nothing received the remote rsync never ran, so the
retry is a first attempt with the same options. `connectionPeak` (the plan-time warning)
and the daemon capacity check use the summed peak of the overlapping stages
(the daemon check already summed both SFTP pools and the rsync exec channels).
The daemon's `--max-conns` check also adds the control RPC connections,
`daemon.RPCConnBudget`: one per RPC in flight plus the keep-alive one. One
stage at a time has at most `--jobs` RPCs in flight; when stages may overlap,
both native stages run per-file RPCs for up to `min(files, --jobs)` files each
and parallel-rsync can add one, so the check counts that sum when it is
larger (`rpcConcurrency`).

**Interruption and resume.** Cancelling the run cancels every overlapping
stage. Running tasks return to pending (native files keep their checkpoints,
rsync its partial files), the run is saved once as interrupted, and resume
applies the same rules to what is left. The run-state format is
unchanged. Native temps are never orphaned (see
[Native temp cleanup](#native-temp-cleanup)).

## Transfer backends

### Native small-file batching

`internal/partition` packs small files with a stable next-fit algorithm. Each
batch owns a disjoint file set; resume deterministically rebuilds batches from
pending tasks. rsync's per-file partial files live next to the destination, so
progress survives re-batching.

### Native multistream

The large-file backend speaks SFTP directly through `github.com/pkg/sftp`; no
CatSync helper runs on the remote. SFTP v3 carries only whole-second mtimes,
so over the ssh transport the exact mtime is set with GNU `touch -m -d @EPOCH`
and resume identity uses `test -ef` (and, for downloads, GNU `find -printf`);
the daemon transport does both through RPCs. See
[Remote requirements](usage.md#remote-requirements).

1. Plan deterministic chunks and persist a local checkpoint before any remote
   write.
2. Create an exclusive same-directory temp object; preallocate and sync.
3. Copy ranges over the stage's shared SFTP sessions (see below); each chunk
   crosses a remote fsync barrier before it enters the checkpoint.
4. Recheck the source, publish with `hardlink@openssh.com` without overwriting
   an existing destination path.
5. Verify final size and mtime.

`hardlink@openssh.com` is required for native uploads; POSIX rename is never
used for publish. Resume validates the checkpoint and temp object, skips
durable ranges, and fails closed if the identity no longer matches.

#### Native temp cleanup

After the publish the temp is a second name of the final file, recorded only
in the task's checkpoint (which exists before the temp does):

- A completed task keeps its checkpoint reference until its temp is gone:
  completion is persisted, then the temp is removed, then the checkpoint is
  retired. Resume's cleanup pass removes a remaining temp before it clears
  the reference.
- A temp removal that finds the run interrupted (the stage's pool ends with
  the cancelled context) dials one BatchMode session, which cannot prompt,
  with a context that ignores the cancellation and gives up after 5 s.
- A resume that restarts a transfer from scratch (no chunk recorded, and the
  temp missing or not matching the plan, for example because the interrupt
  came while the temp was being created) first removes the temp the
  checkpoint names, so the old temp is not orphaned by the new one.
- Only CatSync's own temp of that task is ever removed: a regular file in
  the final's directory named `.catsync-tmp-<name>-<24 hex digits>`. The
  final path and any other name are refused with a warning, and the final is
  never touched.

#### SFTP session lifecycle

Each native stage (native-large and native-small, uploads and downloads) owns
one shared session pool (`multistream.SessionPool`) for the whole stage. The
rules below are for stages that run on their own; while stages overlap, every
pool dial uses BatchMode from the first session on and waits for a slot in
the run's connection budget (see [Stage overlap](#stage-overlap)):

- **Size.** `min(files, --jobs) × --streams`, capped at 64
  (`MaxSFTPStreams`); native-small uses one stream per file. The stage never
  holds more live SFTP sessions than that, counting a dial in flight. The
  hardlink probe and the remote temp cleanup use pool sessions, so they add
  none. The connection warning and the daemon capacity check use the same
  number.
- **Sharing.** Each file leases up to `--streams` sessions and opens its own
  SFTP handles on them. Files get even shares of the pool (water-filled over
  the running files plus the files of the stage still to come, at most
  `min(files, --jobs)` at once), and a file holds its sessions exclusively:
  a file that finds no idle session while the pool is still ramping waits
  for the next one instead of sharing. Every session that becomes idle (dialed
  late, freed by a finished file, or a replacement) goes to the running file
  furthest below its share and joins it mid-copy, unless a file still to
  come needs it. A file that already has a session also leaves one idle
  session for each file of its wave still to come (`--jobs` slots not yet
  taken), so the next file starts at once instead of waiting for the ramp. Only a file that has no session at all while the pool can no
  longer grow shares one (the least-used), which happens only when the
  running files ask for more sessions than are live. A file never gives a
  session back before it finishes. Copy workers borrow whichever of the
  file's handles is free.
- **Ramp-up.** Every dial that may prompt runs alone: the first session, the
  BatchMode probe, and every dial of the eager ramp are dialed strictly one at
  a time, so the pool's own logins never have two prompts pending. The
  hardlink probe and every other routing decision use only the first
  session; the rest of the pool is dialed after routing (`SessionPool.Warm`,
  called before any file of the stage starts). Copying starts as soon as the
  pool is ready (see the next item); the remaining sessions join running
  files in the background, and new handles join the file's writer/reader
  pool while chunks are copying. When the work finishes first, the pending
  dials are aborted and reaped.
- **Concurrent background dials.** Background dials cannot prompt (BatchMode,
  or the daemon transport), so up to `SFTPConfig.DialConcurrency` of them run
  at once, each with its own BatchMode deadline; the default is 4
  (`DefaultDialConcurrency`). sshd's default `MaxStartups 10:30:100` starts
  dropping new connections at random once 10 are unauthenticated at the same
  time, counted over all clients; 4 per pool (and 4 for a whole overlapping
  run, see the login limit under [Stage overlap](#stage-overlap)) leaves room
  for other users, and with
  the default `--streams 4` it brings one file's sessions up in one login
  round trip. On the daemon's TCP transport every session is a TLS handshake
  that holds one of the server's `MaxPendingHandshake` slots (a connection
  that finds none free is closed at once). Exec channels and control RPC
  connections take slots too: sequential RPCs reuse the one keep-alive
  connection, but per-file RPCs that find it busy dial another (up to one
  per job at once). The bound there is therefore at most half the advertised
  limit (1 for a limit of 2 or 3). QUIC SFTP streams take no handshake slot and use the
  default. A dial is counted against the pool size from the moment it is
  reserved until its session is reaped, and a finished dial joins the pool in
  the same step that frees its slot, so live sessions, dials in flight, and
  lost sessions still being reaped never add up to more than the pool size.
  With `SFTPConfig.Admit` (the overlap's connection budget), every dial,
  sequential or concurrent, waits for admission between the reservation and
  the dial, before its deadline starts and without events; the slot is
  returned once the failed dial or the session has been reaped (also for a
  dial aborted by Close or one that completes during Close). A dial waiting
  for admission counts against the pool size and `DialConcurrency` but not
  against `PoolStats.Started` or `Peak`, which count connections.
- **Interactive authentication.** The first session is dialed exactly as
  before and may prompt. For system ssh, `Warm` then dials a probe with
  `-o BatchMode=yes`. If the probe authenticates, nothing in the
  configuration needs input: the pool is ready, and every later dial also
  uses BatchMode (it fails instead of prompting) and keeps ssh's stderr off
  the terminal. If the probe fails for any reason, the pool falls back to the
  historical behavior: every session is dialed in the foreground without
  BatchMode inside `Warm`, after a one-line note, so prompts appear one at a
  time and before any file's progress. A BatchMode dial (the probe or a
  background dial) that has not finished after 5 s plus twice the first
  dial's time (15 s for session 0 of a `NoPrompt` pool, which has nothing to
  scale from) is aborted with `ErrDialTimeout`, because OpenSSH under BatchMode still waits,
  silently, for a FIDO touch: a timed-out probe selects the eager ramp, a
  timed-out background dial stops the ramp. A stage routed to rsync dials
  only the first session (one prompt for a password user). The daemon
  transport never prompts and always ramps in the background. The per-file
  `touch`/`test -ef`/`find` helpers are separate `ssh` processes without
  BatchMode and are not covered by this rule, except while stages overlap
  (`SFTPConfig.NoPrompt`), where they carry BatchMode too. With
  `--ssh-mux auto` they run through the run's master (see
  [SSH connections](#ssh-connections)) and make no login; without a usable
  master each one logs in on its own, and may prompt unless stages overlap.
- **Failures.** The pool's first session failing fails the stage's tasks with
  the cause (checkpoints kept; an authentication cause still triggers
  `--on-auth-failure retry`). A later dial failing only stops the ramp: no
  new dial starts, the stage continues on fewer sessions, and the pool does
  not retry. Concurrent dials that were already in flight are not aborted:
  each finishes under its own deadline and, if it logs in, joins the pool
  (they started before the failure was known, and aborting them would not
  undo the connection attempt). Each failed dial prints one warning, so
  several concurrent failures print several. A session that ends on its own (ssh exits, data connection closes)
  is reaped and never handed out again. Every file holding a handle on it
  fails, keeps its checkpoint, and resumes later; because sessions are
  exclusive unless the pool is oversubscribed, that is normally one file. In
  background mode the pool dials a replacement, which goes to the file that
  lost the session. After every session of an eager pool is lost, a new
  attempt redials only the first session. A handle that joins late and finds
  the temp or source no longer matching the plan stops that file.
- **Durability.** Unchanged: a chunk is checkpointed only after an fsync
  through one of the file's handles succeeds (the server's fsync covers the
  file, not the handle), and a handle that joined late is one more handle to
  the same object. Joining stops before the final sync and close, so both
  cover every handle the file added.
- **Cancellation.** Cancelling the run (or closing the pool) closes every
  session's read end, aborts every dial in flight, and reaps every ssh
  process, including those still dialing. A dial that completes during Close
  is shut down instead of joining the pool.

Setting `CATSYNC_BENCH_TIMING` to a path appends per-session dial start/ready
and per-file first-write/first-chunk events (JSON lines, no paths or
identities) next to the daemon bootstrap phases and `data_dial` events. All of
them go through `benchtiming.AppendLine`: an `O_APPEND` descriptor, one write
call per line, and one process-wide mutex, so concurrent pools and the daemon
client never split or interleave a line.

### rsync

`rsync` owns existing files, delta updates, the mirror stage, and small-file
batches. CatSync uses argument arrays, NUL-delimited file lists, relative
partial directories for non-mirror stages, and never passes a raw user
`--delete`. The mirror stage has no file filter and uses
`--archive --checksum --hard-links --acls --xattrs --partial --delete-delay`.

macOS ships Apple openrsync at `/usr/bin/rsync`; its missing ACL/xattr options
make it unsuitable for `sync`. Install GNU rsync and put it first in `PATH`.

## State, resume, and locks

Each run is a JSON document with a schema version, endpoint identity, config,
timestamps, and tasks. Tasks record source identity, destination metadata,
backend, status, checkpoint reference, attempts, and errors.

- A task is completed only after subprocess success, an unchanged-source check,
  and requested verification.
- On startup, interrupted `running` tasks become `pending`. Before work, the
  executor revalidates the source and destination; a changed source fails the
  task instead of copying it.
- Run state is a snapshot plus an append-only journal (see
  [Run-state journal](#run-state-journal)). Snapshots use temp-file + rename;
  each save appends one checksummed journal record. A save returns only after
  its record is fsynced. Batch running-intent is one record; cancellation is
  checked before launch.
- A completion is persisted before its checkpoint is retired (for native
  tasks, also before the temp the checkpoint names is removed). Crash
  recovery therefore sees either a live checkpoint reference or a harmless
  orphan.
- A run is completed only when no task is left pending or running (see the
  completion guard under [Stage overlap](#stage-overlap)).
- The late phases (conservative rsync completions, mirror reconciliation,
  verification) stop at an interrupt: verification checks it before every
  per-file step, and a manifest, hash-tool probe, or hash batch cut short by
  it fails no task. The unverified tasks are saved as pending with the
  interruption note. On resume, a task whose destination already matches the
  plan is marked completed directly only with `--verify none`; with any other
  verify mode it goes back to the verification stage, so the size or SHA-256
  check is redone instead of being skipped.
- Resume repairs references on already-completed tasks and removes the
  checkpoint directory after a fully successful run.

The destination lock is an OS advisory `flock` on a stable lock-file inode. It
is released by the kernel after a crash, including `kill -9`. Lock files may
remain on disk unlocked; their existence is not ownership. All clients that
share a state directory must be upgraded together, and the state directory
must be on a local filesystem with reliable `flock`.

Run-state compatibility is one-way: new binaries read older additive state,
but older binaries may reject fields written by a newer release. A failure
like `unknown field "transport"` usually means an older `catsync` earlier in
`PATH`, not a corrupt file.

### Run-state journal

Rewriting the whole run document after every task transition costs O(tasks)
bytes and one fsync per save, so O(tasks²) bytes per run. The executor
instead persists transitions through a per-run journal
(`internal/state/journal.go`):

- `<id>.json` is the snapshot. While a journal is active the snapshot has
  `"version": 2` and names a random journal generation.
- `<id>.journal` starts with a header naming its generation, followed by one
  line per commit: the run header plus every task that changed since the
  previous commit. Each line carries a CRC-32C of its payload.
- Load reads the snapshot and, when the journal's generation matches,
  replays the records in sequence. A journal with a different generation is
  stale (its records are already in the snapshot) and is ignored. Replay
  stops at the first damaged, torn, or out-of-sequence line. A damaged
  header or a checksummed record that cannot apply is reported as corrupt.
- **Group commit.** A save stages its change under `runMu` and then waits
  for durability with `runMu` released. The first waiter writes and fsyncs
  every queued record at once; saves that arrive during that fsync share the
  next one. A save never returns before its own record, and every record
  staged before it, is durable. Every save-then-act rule above is unchanged:
  the act happens after the save returns.
- **Failure.** If a write or fsync fails, that commit and every commit
  staged behind it fail (callers roll back in memory as before). The next
  save writes a complete snapshot under a new generation, so bytes the
  failed write may have left in the journal are never replayed.
- **Snapshot replaced by another writer.** Before appending, a commit checks
  that the snapshot is still the file its generation belongs to (same
  inode). Another process listing runs can rewrite a running run's snapshot
  through interrupted-state recovery. When that has happened, the commit
  writes the durable state as a new generation instead of appending records
  that nothing would read.
- **Compaction.** Once the journal exceeds 1 MiB and twice the snapshot, the
  durable state is written as a new snapshot generation (temp file, fsync,
  rename), then a new journal replaces the old one. A crash between the two
  steps leaves a snapshot whose generation matches no journal, which is
  complete on its own. Total bytes written stay linear in the number of
  changes.
- **Close.** Before the destination lock is released, the executor writes
  the durable state as a plain `"version": 1` document and removes the
  journal. A run that completes, fails, or stops after one Ctrl-C or
  SIGTERM therefore leaves the historical single-file format. Only a
  process that is killed, loses power, or gets a second signal while running
  leaves a version-2 snapshot and a journal behind.

Compatibility. Version-1 files, including every run written before the
journal existed, load and resume exactly as before; the first save of a
resumed run writes a version-2 snapshot. An older binary that meets a
version-2 snapshot fails safely: it reports `unsupported schema version`
for that run and never resumes from the stale snapshot or touches the
journal. Because `catsync status`, `resume` without an ID, and the
automatic resume in `copy`/`sync` list every run, the older binary fails
those commands while such a run exists. Running `catsync resume` with the
newer binary finishes the run and leaves a version-1 document. Older
binaries ignore `.journal` files, since they list only `*.json`.

## Daemon transport

The daemon transport is opt-in and changes only the remote data path. Planner,
checkpoints, publish rules, and verification stay the same.

```text
server_hello -> client_hello -> bind -> ready -> ready_ack -> active_ack
```

Both sides create a fresh ECDSA P-256 self-signed leaf per run. The client
verifies and pins the exact server DER; the server does the same for the
client. The listener is created only after the client identity is verified,
and the accept loop starts only after `active_ack`.

### Data planes

| ALPN | Purpose |
| --- | --- |
| `catsync-http/1.1` | Strict JSON control RPC over mutual TLS. |
| `catsync-sftp/1` | Byte tunnel to a real per-stream `sftp-server` child. |
| `catsync-exec/1` | Framed rsync server process with a validated argv. |

Control operations are manifest, mkdir, metadata, hash, stat, and samefile.
Streams are NDJSON; only a final `end{count}` record makes a result valid.
Every RPC/control JSON message enforces frame bounds, duplicate-key rejection,
unknown-field rejection, and version checks.

QUIC is one connection per run, TLS 1.3 mutual auth, pinned leaf, ALPN
`catsync-quic/1`, no 0-RTT. The first byte of every stream selects
CONTROL/SFTP/EXEC; each type has its own budget so control retains capacity.
The connection is single-per-run and explicit stream-credit release is
required. QUIC is still experimental on some public paths.

The local rsh agent bridges rsync's `-e "<catsync> rsh"` to the exec channel
with a private 0700 directory, a 0600 Unix socket, same-uid peer credentials,
and a random per-run environment token. That keeps direct mode at one SSH
bootstrap session.

### TCP connection reuse

Direct TCP opens a separate pinned TLS connection for each SFTP stream and
each rsync exec channel. Two mechanisms make the extra connections cheaper:

- **TLS 1.3 session resumption.** The TCP listener issues session tickets,
  and each client run keeps one in-memory session cache shared by its HTTP,
  SFTP, and exec dials. A resumed handshake skips the certificate messages
  and both signatures, and still runs a fresh ECDHE exchange (`psk_dhe_ke`
  only). It saves CPU and handshake bytes, not round trips: full and resumed
  TLS 1.3 handshakes are both 1-RTT.
- **HTTP keep-alive for control RPCs.** RPCs reuse one idle pinned
  connection for up to 30 s (the server's HTTP idle timeout is 60 s). Most
  RPCs are sequential. When up to `--jobs` per-file RPCs run at once, the
  extra connections close after their response, as before keep-alive.

Resumption keeps the security model unchanged:

- Pinning runs in `VerifyConnection` on both sides. Go's `crypto/tls` calls
  it on every handshake, including resumed ones, and passes the peer
  certificate restored from the session. `VerifyPeerCertificate`, which Go
  skips on resumption, is not used.
- Before the server accepts a ticket, it checks that the stored client
  certificate is not expired and that it still verifies against the pinned
  client CA pool. A ticket can only hold the pinned client certificate,
  because only that certificate completes a full handshake.
- To use a ticket, the client must prove it holds the resumption secret
  from the original authenticated handshake (the PSK binder). A copied
  ticket without that secret is rejected.
- Ticket keys are random, generated by `crypto/tls`, held only in the
  memory of one `catsyncd` process, and never written to disk. A ticket from
  another run or another `catsyncd` instance does not decrypt, so the client
  falls back to a full pinned handshake.
- A ticket lasts no longer than the process, the 7-day `crypto/tls` ticket
  limit, or either run certificate's `NotAfter`, whichever ends first.
- 0-RTT stays off. `crypto/tls` only supports early data for QUIC. The QUIC
  listener issues no tickets, and its single connection makes resumption
  pointless.
- The client's session cache holds the resumption secrets. Like the
  private key, the cache lives in memory for one run and is never stored.

Keep-alive does not change drain or liveness. `rpcActive` counts RPC
handlers, not connections. DRAINING closes idle connections together with
everything else. The "control channel silent" check depends on SSH pings or
detached heartbeat RPCs, not on connection activity.

The idle RPC connection holds one slot of the server's global `--max-conns`
budget. It never blocks a data connection: when the budget is full, the
server closes the least recently used idle RPC connection to admit the new
one. Idle means no request bytes were read since the last response was
written. A connection that never carried a request also counts once it is
100 ms old: `net/http` pools such a connection when a dial finishes after
another connection already served the request. If an RPC connection is
about to become idle (its handler returned, or it is an unused connection
younger than 100 ms), the server waits for it, at most 250 ms, before it
refuses. It never closes an RPC connection with a request in progress, or
an SFTP or exec connection. Before a direct-TCP transfer starts, the client
checks that the planned SFTP and exec peak, plus `--jobs` + 1 control RPC
connections (one per-file RPC per job, and one for sequential RPCs and the
heartbeat; more when transfer stages overlap, see
[Stage overlap](#stage-overlap)), fits `--max-conns`. If it does not, the run fails with
`CONNECTION_LIMIT` before anything is written.

The server can close an idle connection just as the client sends a request
on it: at its HTTP idle timeout, when `--idle-timeout` is shorter than the
client's 30 s (the client does not learn `--idle-timeout`), when it evicts
the connection at `--max-conns`, or while draining. `net/http` then retries
the request on a fresh connection, but only for routes marked replayable,
and possibly after the server already ran the handler, because the whole
request may have been written before the close. Each route therefore has an
explicit decision in `internal/daemon/rpc_replay.go`, with the reason a
second run is safe. Today all nine routes are replayable: the read-only
routes, `mkdir` (`MkdirAll`), `metadata` (absolute values), `handoff`
(compare-and-swap), `heartbeat`, and `bye`. Streaming routes are retried
only before the first response byte. `net/http` does not retry on a
connection that was never reused, such as an unused pooled one, so the
client replays a replayable route once itself in that case, if no
response byte arrived. A route without a decision is not
retried, and a test fails until one is added. The marker is a zero-length
`Idempotency-Key` header, which `net/http` never sends.

A data dial that fails reports what happened. `TLS_PEER_MISMATCH` means a
trust check failed: the pin, the pinned chain, a TLS alert from the server,
or a peer that does not speak TLS. A connection the server closed before
the handshake (budget full, handshake timeout, or shutting down), a
cancellation, or a timeout is `CONTROL_CHANNEL_LOST`, and the message names
the possible causes.

With `CATSYNC_BENCH_TIMING`, every data connection (TCP) or SFTP/exec stream
(QUIC) adds a `data_dial` event with `transport`, `channel`, `duration_us`,
and `resumed`. A failed dial also has `error` (the protocol code) and
`reason`: `peer_closed`, `cancelled`, `timeout`, `connect_failed`,
`pin_mismatch`, `cert_rejected`, `tls_rejected`, `alpn_mismatch`,
`handshake_failed`, or `client_closing` for a dial that failed after the
client began closing. The fields are additive; the phase events are
unchanged.

### SSH bootstrap lifecycle handoff

Direct TCP and direct QUIC use the SSH bootstrap only to establish trust.

1. `catsyncd` is launched under `setsid -w` in a new OS session.
2. Certificates are exchanged and pinned; the authenticated data control
   channel passes its control precheck.
3. The client sends `/v1/handoff` with the bootstrap session id.
4. The server writes `detached`, closes SSH stdio, and stops treating SSH
   EOF/bye as shutdown authority.
5. The client kills only its local bootstrap `ssh` process.
6. Data heartbeats and `/v1/bye` own the lifecycle. A client crash is detected
   by a bounded heartbeat timeout; normal completion drains and exits.

The worker is one-shot. There is no permanent listener or service. SSH-forward
is intentionally excluded because its data path lives inside the SSH channel.
If handoff is unavailable, the client warns and stays on the SSH-bound
lifecycle; it never silently falls back. Losing the direct data connection
later is a safe failure with checkpoint/resume, not a no-SSH re-authentication
mechanism.

See [ssh-handoff.svg](assets/ssh-handoff.svg).

## SSH connections

With the SSH transport, CatSync starts two kinds of `ssh` process:

| Kind | Examples | Multiplexing (`--ssh-mux auto`, Unix) |
| --- | --- | --- |
| Data streams | `ssh -s sftp` sessions (including the pool's BatchMode probe), rsync `-e ssh`, and the overlap's no-prompt probe, which stands for them | Always opt out: `-o ControlMaster=no -o ControlPath=none` |
| Short commands | manifest, `mkdir -p`, root check, `touch`, `test -ef`, identity, SHA-256 | Through the run's master: `-o ControlMaster=no -o ControlPath=<private socket>` |

`startSSHMux` runs once from `ensureRemote`, before planning. It first runs
`ssh -G` (no connection). If that fails, or if `ssh_config` already sets a
`ControlPath` for the host, the run's effective mode becomes `off`: no master
and no multiplexing option on any command, so a user's own master (MFA,
bastions) keeps working as before. Otherwise it starts the master
(`ControlMaster=yes`, `-N -f`, `ControlPersist=60`, `ServerAlive*`, and
`ConnectTimeout=30` only when `ssh -G` reports none), so authentication happens
once and before progress output. `closeRemote`, which every entry point defers,
sends `ssh -O exit` and removes the 0700 control directory under `/tmp`. The
master is started with `os/exec`, not `process.Run`: `ssh -f` leaves the
process group after authenticating, and the group cleanup in `process.Run`
would race that step and could kill a ProxyCommand helper the master still
needs.

Every short command runs through `sshmux.Master.Run` (`RunGated` from the
executor, which applies the overlap's login limit to direct attempts only):

- A gate allows two mux clients at a time (`DefaultMaxClients`), so the
  master's connection stays within common sshd `MaxSessions` values.
- OpenSSH's mux client already connects directly when the socket is gone or
  the master answers a session request with a failure (what `MaxSessions`
  causes: "mux_client_request_session: session request failed: Session open
  refused by peer"). `Run` lowers the gate by one per refusal and stops using
  the master when even one session is refused.
- Some mux failures are fatal in OpenSSH (exit 255 after "write packet",
  "send fds failed", or a master that dies mid-session with nothing on
  stderr). `Run` retries such a command once with `ControlPath=none` when it
  wrote no stdout and no stderr other than mux messages; with empty stderr it
  also requires the socket to have stopped answering. Every command routed
  through `Run` is idempotent or read-only.
- Mux messages are filtered out of the stderr callers see, so error text and
  authentication classification see the real error. A "Control socket
  connect" message marks the master dead, and later commands go direct
  without trying the socket.
- A keepalive goroutine connects to the socket every 20 seconds and reads the
  master's hello. Any mux client counts as activity for OpenSSH, so this keeps
  the 60-second `ControlPersist` from expiring during long data stages, and a
  refused connection marks the master dead.

While transfer stages overlap (see [Stage overlap](#stage-overlap)), every
ssh argv also carries `-o BatchMode=yes`: data streams after the opt-out,
short commands after the program. A short command keeps it when `Run`
rewrites `ControlPath` to `none` for a direct retry, and OpenSSH's own direct
fallback uses the same argv, so no fallback can prompt during the overlap.
The master is never started then: it starts once, in the foreground, before
planning.

With the user's own master (`ssh -G` shows a `ControlPath`, effective mode
`off`), CatSync adds no `ControlMaster`/`ControlPath` option anywhere; the
pool's BatchMode probe and background dials, the overlap's no-prompt probe,
and the BatchMode helpers then all go through the user's master as
`ssh_config` says.

Signals: `signalContext` handles SIGINT, SIGTERM, and SIGHUP (unless SIGHUP is
ignored, as under `nohup`). The first cancels the run, so the deferred cleanup
runs. A second one calls `sshmux.CloseAllNow` (a 2-second bounded
`ssh -O exit` and directory removal for every registered master) and then
re-raises the signal with its default action. After SIGKILL nothing runs: the
master exits within `ControlPersist` (60 s) once the keepalive stops, and the
next master start removes control directories whose socket refuses
connections, or that have no socket and are over an hour old.

Data streams opt out because multiplexed channels share one TCP congestion
window and per-connection SSH windows. The master's `ServerAlive` settings make
a master with a dead TCP connection exit within about 45 seconds; commands
waiting on it then connect directly. `plan` and `sync --dry-run` start no
master. The daemon transport also starts none: its short operations are RPCs,
and its bootstrap `ssh` is unchanged so the detached handoff and `ssh-forward`
tunnel behave as before. The setting is per invocation and is not part of run
state.

The control socket gives any process of the same user (and root) the
authenticated connection for the run's duration, the same exposure as an
`ssh-agent` socket. The 0700 directory, checked for owner, mode, and type,
keeps other users out.

## Progress and verification

Progress aggregates successful write-byte deltas from all active backends.
Native multistream reports range writes; rsync reports per-batch progress.
The display includes percentage, logical bytes, speed, elapsed, ETA/ETD,
connection count, finished/checked/skipped files, and up to five active
transfers. Logical progress is not a network-byte counter. On a terminal,
each line is cut to the window's width (read before every redraw) so a
redraw never wraps; the final line shows the run's average speed instead of
the current rate.

Verification is a completion gate:

| Mode | Behavior |
| --- | --- |
| `none` | Backend success + source unchanged. |
| `size` | Receiving-side size must match. |
| `auto` | Size, then SHA-256 when a remote hashing utility exists. |
| `sha256` | Size + SHA-256, or fail if no remote hashing tool. |

The remote hashing utility reads only remote content and returns digest
records; CatSync never downloads files just to hash them.

## Compatibility and limitations

- `CATSYNC_SSH` and `CATSYNC_RSYNC` replace programs for diagnostics/tests.
  `CATSYNC_SSH` must be a single whitespace-free token.
- An explicit `--port` is recorded and applied to every SSH/SFTP/rsync path,
  including the multiplexing master and `ssh -O exit`.
- SSH connection sharing is Unix-only; Windows builds never add
  `ControlMaster`/`ControlPath` options.
- The source is not a snapshot. A file changed between checks fails its task.
- `copy` does not transfer symlinks/special files; `sync` may delegate them to
  the final rsync pass.
- Native multistream handles new files only; modified large files use rsync.
- Remote-to-remote copies are unsupported.
- Default verification can complete with size-only and a post-completion
  warning if the remote has no SHA-256 tool.
- Remote manifests are buffered in memory during collection.

## References

- <https://github.com/pkg/sftp>
- <https://github.com/RsyncProject/rsync/blob/master/rsync.1.md>
