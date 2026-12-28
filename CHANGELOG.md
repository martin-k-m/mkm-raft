# Changelog

All notable changes to quorum are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions will
follow [semantic versioning](https://semver.org/spec/v2.0.0.html).

The history below is the milestone plan in
[docs/DESIGN.md](docs/DESIGN.md) §8 as it was actually built. All seven
milestones are done, and they ship together as 0.1.0.

## [Unreleased]

### Added

- `go run ./cmd/demo` runs a cluster as real processes, kills and restarts the
  leader, checks that no acknowledged write was lost, and measures throughput,
  latency, memory and the slowest disk sync.
- `quorum serve -snapshot-trailing`: how many log entries to keep below each snapshot.

### Changed

- With compaction on, a node keeps as many log entries below its snapshot as there are between
  two snapshots. A follower that is a little behind is sent those, and no longer the whole
  snapshot. The log takes more memory and disk. See
  [docs/TRAILING-ENTRIES.md](docs/TRAILING-ENTRIES.md).
- The log file has a new record type, 5, for the first entry of each write. Old data
  directories open as before. An older version cannot open a log that this one has written
  to.
- A node that comes back with an empty disk under its old id now stops with an error. It
  needs a new id. See [docs/BUGS.md](docs/BUGS.md) §38.
- The log file has a new record type, 6, for the number of a disk. Old data directories open
  as before. An older version cannot open a log that this one has written to.
- Every write to the log now fills whole blocks of 4,096 bytes, with a new record type, 7. The log
  takes more space until the next restart or compaction: 81.9 MB instead of 5.9 MB after 20,000 writes of 256
  bytes from one client. Writes were 4 to 17% slower on one busy laptop. Old data directories open as
  before. An older version cannot open a log that this one has written to. See
  [docs/DECISIONS.md](docs/DECISIONS.md) §11.
- Reads no longer write a log entry. The leader confirms with a majority that it
  still leads, once for all waiting reads. 3 nodes on loopback, 64 clients: 525
  reads/s with one log entry and fsync per read, 36,703 with batched `ReadIndex`.
  Much of that is batching. A node running an older version does not answer the new
  message, so upgrade a majority before relying on reads. See
  [docs/DECISIONS.md](docs/DECISIONS.md) §3.

### Fixed

- A power cut during a write could take the acknowledged entry before it, on a drive that
  destroys the sector it is writing. No write shares a block with an earlier one any more. Tested on
  a model of such a drive, not on a real one. See [docs/BUGS.md](docs/BUGS.md) §39.
- A power cut during a restart could damage old log entries, on a drive that destroys the
  sector it is writing. A start now writes the log to a new file and renames it into place.
  It needs free space for a second copy of the log. Without it, the node warns and writes in
  place as before. See [docs/BUGS.md](docs/BUGS.md) §36.
- One damaged byte in the middle of a log made a node start without every entry after it. It
  now refuses to start and leaves the log alone. A write cut short by a crash is still
  dropped, and the node starts. See [docs/BUGS.md](docs/BUGS.md) §37.
- A node with an empty disk under its old id could help elect a leader that overwrote
  committed entries. Nodes that had heard of the old disk now ignore it. One case is left, where
  it hears first from a node that never heard of the old disk. See [docs/BUGS.md](docs/BUGS.md) §38.
- `quorum put` with an unquoted space in the value, or without `-value`, stored the wrong
  value and printed ok. Leftover arguments are now refused by every subcommand. See
  [docs/BUGS.md](docs/BUGS.md) §32.
- A second `quorum serve` on a data directory in use cut the log of the running node and
  could lose acknowledged writes. It is now refused. See [docs/BUGS.md](docs/BUGS.md) §31.
- The linearizability checker, here and in `lincheck`, accepted an empty value as the
  answer to any read of a key that exists. See [docs/BUGS.md](docs/BUGS.md) §30.
- A node that was cut off while it was removed never learned of it. It kept asking for
  votes, and a request waiting on it was never answered. The leader now tells it when
  it asks. See [docs/BUGS.md](docs/BUGS.md) §29.
- On Windows, a power cut after a compaction could bring the old log or snapshot
  back and lose what was acknowledged since. Renames are now written through. See
  [docs/BUGS.md](docs/BUGS.md) §28.
- A leader that could send but not receive stopped the whole cluster, and a node that
  had been cut off deposed the leader when it came back. Nodes now ask before they
  start an election (pre-vote), and a leader without a majority steps down
  (check-quorum). See [docs/BUGS.md](docs/BUGS.md) §27.
- With compaction off, a node far behind on a slow link never caught up and kept
  interrupting the cluster. See [docs/BUGS.md](docs/BUGS.md) §26.
- A snapshot that took longer than an election timeout never installed, and a peer
  that stopped answering collected messages without limit. See
  [docs/BUGS.md](docs/BUGS.md) §24 and §25.
- With snapshots on, a write could wait for the next heartbeat while every node
  was idle. See [docs/BUGS.md](docs/BUGS.md) §20.
- A leader repairs a long conflicting log a term at a time, not an entry at a time.
  See [docs/BUGS.md](docs/BUGS.md) §21.
- One malformed command sent to the RPC port was committed and then stopped every
  node, again on each restart. It is now refused before it enters the log, and
  one already in a log is skipped. See [docs/BUGS.md](docs/BUGS.md) §19.
- A process crash between a write and its fsync, followed by a power cut, could
  lose an acknowledged entry or a granted vote, because recovery trusted what it
  read back without syncing it. Recovery now writes the log back over
  itself and syncs that, which also covers a failed fsync, after which the kernel may drop
  the data and report the next fsync as fine. A read error during recovery now
  stops the start. It used to cut the log off at that point. See [docs/BUGS.md](docs/BUGS.md) §18.
- Six bugs in the snapshot, recovery and membership paths, found while building
  a new crash simulator: a follower could claim, and even commit, entries it had never
  checked; a power cut during a snapshot install could leave a broken log; some
  requests were never answered; two membership bugs could leave the cluster
  unable to elect anyone; and a new log file's name was not synced. See
  [docs/BUGS.md](docs/BUGS.md) §9 to §14.
- Three more, found in review: a write or read whose log entry was discarded
  could wait for ever; a late rejection from a removed node started an endless
  exchange; and directory fsync errors were ignored, with a new data directory
  never synced. A node now refuses to run if a directory cannot be fsynced,
  except on Windows. See [docs/BUGS.md](docs/BUGS.md) §15 to §17.
- A membership change to nodes the leader has no address for was accepted and stopped
  the cluster for good. It is now refused. See [docs/BUGS.md](docs/BUGS.md) §33.
- Recovery cut everything after a damaged record from the log and said nothing. It now
  logs how much, and saves the bytes beside the log. See [docs/BUGS.md](docs/BUGS.md) §34.
- A connection for large messages that went dead without closing kept a follower behind
  for ever. It is now given up after a time that grows with the size of the message. See
  [docs/BUGS.md](docs/BUGS.md) §35.

### Added

- A deterministic crash simulator over the real server, storage and Raft code,
  with power cuts between disk operations, and `tools/planted_bugs.py`, which
  puts bugs back to show the simulator reports them. See
  [EXPLAIN.md](EXPLAIN.md).
- `quorum serve -snapshot-threshold` to turn log compaction on.
- `bench/compaction.py`, which measures disk use and restart load with and
  without compaction.

- A cluster dashboard in [dashboard/](dashboard/README.md): a React and
  TypeScript page, a REST API with Server-Sent Events, the history in Postgres,
  and `docker compose up` for the whole thing. It is a separate Go module and no
  Raft code changed.

## [0.1.0] - 2026-09-16

### Added

- **Leadership transfer** (`raft.Node.TransferLeadership`,
  `server.Server.TransferLeadership`, `quorum transfer`). A leader hands over
  to a chosen voter: it stops taking proposals, brings the target's log up to
  its own, then sends it a `TimeoutNow` so the target starts an election it
  wins. The cluster changes leader in one term with no leaderless window, which
  is what makes removing a leader graceful. A transfer that has not finished
  within one election timeout is abandoned and the leader resumes serving. See
  [docs/DECISIONS.md](docs/DECISIONS.md) §9.

- **Measured performance, and the evidence behind the correctness claims.**
  [docs/BENCHMARKS.md](docs/BENCHMARKS.md) records write and linearizable-read
  throughput and latency (median and p99) on 3- and 5-node clusters, the
  distribution of leader-election time over 25 trials, and throughput across a
  partition heal, with the machine and the exact commands named;
  [`bench/`](bench) regenerates all of it. The headline finding is that
  throughput is flat regardless of client concurrency, because there is one
  `fsync` per log entry and no batching — a CPU profile puts 82% of samples
  inside that single `fsync`. [docs/DECISIONS.md](docs/DECISIONS.md) records
  the choices that had a real alternative, including the known gaps.

- **A randomized linearizability soak** (`internal/server/soak_test.go`,
  behind `-quorum.soak`). Randomized partitions across arbitrary groupings, a
  lossy network, and crash-restart of a random node mid-write, on 3- and
  5-node clusters, every schedule reproducible from its seed. Runs nightly in
  CI along with a repeated `-race` suite.

- **M7 — dynamic membership by joint consensus** (`internal/raft/config.go`).
  The voting configuration is a value the cluster agrees on, carried in the
  replicated log, so a node derives its membership from its own log. A change
  passes through a joint configuration in which every decision needs a
  majority of both the old and the new voter sets. A removed node's vote
  request is ignored outright so it cannot disrupt the cluster by campaigning
  at rising terms. Swapping in `strata` as the storage backend was the other
  half of M7 as sketched and was dropped on purpose; see DESIGN.md §10.4.

- **M6 — a linearizability checker, and the read barrier it forced**
  (`internal/checker`). Given a recorded history of concurrent client
  operations, decides whether it could have come from a single sequential
  key-value store, via a Wing–Gong-style backtracking search over each key's
  independent sub-history. Run against a live 3-node cluster under concurrent
  clients and a partition held open longer than a full election cycle:
  25 fault-injected schedules, 3,000 operations, 0 violations.

- **M5 — fault injection against the real networked server**
  (`internal/transport`). `Block`/`Unblock` for two-way partitions and a
  probabilistic drop rate, applied to the actual TCP path rather than to a
  simulation, so what M2 proved about the protocol is checked again over the
  wire.

- **M4 — real transport, server loop, and a runnable binary**
  (`internal/transport`, `internal/server`, `cmd/quorum`). `net/rpc` with
  `encoding/gob` between nodes, a single event-loop goroutine owning each node
  end to end, and a CLI: `quorum serve` runs a node, `quorum put`/`get`/`delete`
  talk to a live cluster. Only the leader accepts those; a follower rejects the
  call and names the current leader, and the CLI prints that hint rather than
  following it, so retrying against the named node is the caller's job.

- **M3 — durable storage and crash/restart** (`internal/storage`). A
  length-prefixed, CRC32-checked, fsynced log holding term, vote and entries. A
  crash-fuzz test truncates the file at every byte offset and checks that
  recovery always yields a clean prefix rather than corruption.

- **M2 — deterministic network simulator** (`internal/testsim`). A seeded,
  single-goroutine virtual-clock cluster with message drop, duplication and
  delay, plus partition and heal, so any run reproduces exactly from its seed.

- **M1 — the pure Raft core** (`internal/raft`). Leader election and log
  replication as a state machine with no I/O, no clock and no goroutines,
  driven entirely by `Step(message)` and `Tick()`. Enforces the log-matching
  consistency check on append, the up-to-date restriction on granting votes,
  and current-term-only commitment (the Figure-8 guard).

- **Design document** ([docs/DESIGN.md](docs/DESIGN.md)). The guarantee on
  offer, what is deliberately out of scope, and the seven-milestone plan the
  rest of this list follows.

### Fixed

Five bugs so far, four of them found by the linearizability checker. Full
write-ups, with the mechanism and the regression test for each, are in
[docs/BUGS.md](docs/BUGS.md).

Two in the checking apparatus itself, which are the ones that decide whether
any other result means anything:

- **Timed-out and errored writes were dropped from recorded histories.** A
  write whose outcome the client never learned may still commit, so removing it
  is unsound in both directions: it manufactures false violations, and it can
  hide real ones. `checker.Op` gained `InDoubt` (Jepsen's `:info` case), checked
  as an optional operation that may be placed anywhere at or after its call or
  left out entirely. The first fix covered timeouts; the randomized soak later
  found the same hole one branch away, for a `Propose` that returns an *error*
  because the node lost leadership or stopped before it observed the commit —
  neither of which means the entry failed to commit elsewhere. That second gap
  produced eight false violations on the soak's first run and is fixed in all
  three chaos harnesses. See BUGS.md §4 and §5.

Three found by building and running the M6 checker, all within that milestone:

- **Tied timestamps were treated as a forced ordering.** Two operations whose
  `Return` and `Call` landed on the same instant, routine on a clock of finite
  resolution, each looked from the other's perspective as though it had to go
  first. That is a false deadlock in the search: a real linearization existed
  and the checker could not reach it. Fixed by comparing strictly, so tied
  instants count as concurrent. This was a checker bug, not a system bug, and
  it had to go first before any result the checker reported meant anything.

- **`Server.Get` was a plain local read and could go stale under a partition.**
  It answered from `fsm.FSM.Get` directly, so a leader that had lost contact
  with the majority but had not yet been told to step down kept serving reads
  from data the real majority had already moved past. With the fault window
  widened past what an election needs, the checker found genuine violations.
  Fixed by giving `Get` a linearizable read barrier: it commits a no-op through
  the normal replication path and answers only once that entry applies, so an
  isolated node's barrier never commits and the read never answers instead of
  answering wrong. Same fail-closed choice §1 already made for writes, now for
  reads. The cost is real: every `Get` now pays a replication round trip and a
  durable log entry.

- **The pending map was keyed only by log index.** An isolated former leader's
  uncommitted tail is truncated and overwritten when it reconnects, and Raft
  reuses indices, so the same index later holds an unrelated entry. The
  original caller was resolved as if that later commit were theirs, meaning a
  stranded write could report success for data that was in fact discarded.
  Exposed by the fix above, since the read barrier made pending entries much
  more common. Fixed by tagging each pending entry with the term it was
  proposed in and resolving as success only when the entry that actually lands
  at that index still carries that term.

[Unreleased]: https://github.com/martin-k-m/quorum/compare/v0.1.0...main
[0.1.0]: https://github.com/martin-k-m/quorum/releases/tag/v0.1.0
