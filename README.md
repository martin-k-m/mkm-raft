# mkm-raft

**A key-value store in Go that copies every write across 3 or 5 nodes with the Raft consensus algorithm, written from the protocol up.** It offers `get`, `put` and `delete` on single keys, and a live dashboard where you can stop the leader and watch an election.

The project used to be named quorum. The command, the Go module and the dashboard page still use that name.

[![CI](https://github.com/martin-k-m/mkm-raft/actions/workflows/ci.yml/badge.svg)](https://github.com/martin-k-m/mkm-raft/actions/workflows/ci.yml)

**Measured:** 200 randomized schedules over real sockets, with partitions, a lossy network and node restarts, 0 violations (nightly soak, 24 December 2026). That soak stops nodes cleanly and never cuts power. A separate crash simulator does, on a simulated disk and network: 20,000 schedules, 366,951 power cuts and 157,291 process crashes, 0 violations (CI, 24 December 2026). [All results](#how-it-was-tested).

**Being fixed:** two known disk-error bugs (on `main`, a disk read error or a failed `fsync` can lose acknowledged data). See [open bugs](#open-bugs).

<img src="docs/img/dashboard.png" width="640" alt="The cluster dashboard: node 3 is stopped, node 2 leads term 2, and a write has committed on the two remaining nodes">

*The dashboard after stopping the leader. The other two nodes elected a new one, and the next write still committed.*

## Try it

You need Go 1.24 or newer.

```sh
git clone https://github.com/martin-k-m/mkm-raft && cd mkm-raft
go run ./cmd/demo
```

It starts three nodes as separate processes, writes and reads, kills the leader while clients write, restarts it, reads every acknowledged write back from it, and measures. Then it removes the processes and data. This is one real run, with snapshots on and the default 100 ms tick:

```
machine: Intel(R) Core(TM) Ultra 9 285H, 14 logical CPUs, linux/amd64 under WSL2, go1.26.8

3 nodes running as 3 processes, snapshot every 1000 entries. Node 3 leads.
put hello=world, get hello -> "world"

kill -9 node 3 (the leader) while 8 clients write
failover: 1050.2 ms until a write was acknowledged again (node 1 leads)
restart node 3: it missed at least 1504 writes, so it needs a snapshot from the leader
node 3 caught up and took the lead back in 152.0 ms
read 1811 acknowledged writes back from node 3: 0 lost, 0 wrong

128 byte values, 3s per row, all reads and writes at the leader
| op    | clients | per second |      p50 |      p99 | slowest fsync |
|-------|--------:|-----------:|---------:|---------:|--------------:|
| write |       1 |        364 |   2.7 ms |   4.3 ms |       10.8 ms |
| write |      16 |       2293 |   6.8 ms |  13.5 ms |       11.0 ms |
| write |      64 |       8369 |   7.1 ms |  16.1 ms |       10.8 ms |
| read  |       1 |       1975 |   0.5 ms |   0.9 ms |        0.0 ms |
| read  |      16 |      15801 |   0.9 ms |   2.4 ms |        0.0 ms |
| read  |      64 |      36703 |   1.6 ms |   4.4 ms |        0.0 ms |

resident memory: node 1 20 MiB, node 2 21 MiB, node 3 22 MiB

One machine, loopback: no real network. All nodes share one disk.
Done in 32s. Processes and data are removed.
```

These numbers are from one laptop over loopback, not a real network. Reads are faster than writes because they do not touch the disk: the leader asks the other nodes whether it still leads, once for all the reads that are waiting. The last column is the slowest disk sync on any node during the row. If a write p99 is close to it, the disk was slow, not the protocol. `-nodes 5` runs five nodes. It is not a power cut test: the kill stops a process, not the disk. That is what the [crash simulator](#snapshots-and-power-cuts) is for.

## Run it

You need Docker.

```sh
git clone https://github.com/martin-k-m/mkm-raft && cd mkm-raft
docker compose up --build   # then open http://localhost:8080
```

Built with Claude Code.

## Also here

- **[lincheck](lincheck/)**: the linearizability checker, usable against other systems through a small adapter.

## Quick start

### The dashboard

The `docker compose` command above starts a three-node cluster you can write to, and whose nodes you can stop and start while you watch the elections. The page is React and TypeScript on a small Go API, with the history in Postgres. The dashboard was built with Claude Code under Martin Muskov's direction. Details: [dashboard/README.md](dashboard/README.md).

### Use it from the command line

You need Go 1.24 or newer.

```sh
go build ./cmd/quorum
PEERS=1=localhost:9001,2=localhost:9002,3=localhost:9003
./quorum serve -id 1 -peers $PEERS -data ./data1 &
./quorum serve -id 2 -peers $PEERS -data ./data2 &
./quorum serve -id 3 -peers $PEERS -data ./data3 &
```

Only the leader accepts requests. A follower names the leader, and you retry there. The leader can be a different node on your run.

```
$ ./quorum put -addr localhost:9001 -key hello -value world
quorum: not the leader; current leader is node 3
$ ./quorum put -addr localhost:9003 -key hello -value world
ok
$ ./quorum get -addr localhost:9003 -key hello
world
$ ./quorum delete -addr localhost:9003 -key hello
ok
$ ./quorum get -addr localhost:9003 -key hello
quorum: key not found
```

To take a leader out of service without waiting for an election timeout, hand leadership to another voter:

```
$ ./quorum transfer -addr localhost:9003 -to 1
ok: transferring leadership to node 1
```

The command returns when the request is accepted. The new leader takes over after one round of votes. `./quorum members -addr localhost:9001` shows the voters and who leads.

## How it works

With a majority of nodes reachable it serves reads and writes. With only a minority it commits no writes and answers no reads, so the copies cannot drift apart. The store has no third-party dependencies.

```mermaid
flowchart LR
    CLI["quorum put / get / delete"] -->|net/rpc| LOOP

    subgraph NODE["One node"]
        LOOP["internal/server<br/>one event loop goroutine"]
        RAFT["internal/raft<br/>pure state machine<br/>Step and Tick"]
        DISK[("internal/storage<br/>CRC32 and fsync")]
        MAP["internal/fsm<br/>key-value map"]
        NET["internal/transport"]
        LOOP -->|messages and ticks| RAFT
        LOOP -->|persist first| DISK
        LOOP -->|apply committed entries| MAP
        LOOP -->|then send| NET
    end

    NET <-->|net/rpc over TCP| PEERS["Other nodes"]
```

The Raft core has no I/O, no clock and no goroutines. It takes a message or a tick and changes its own state. The server around it writes that change to disk and only then sends the messages it produced. This split is what lets a seeded simulator drive the same core with dropped, duplicated and delayed messages.

A write goes like this:

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Leader
    participant F as Followers
    C->>L: put key value
    L->>L: append to log, fsync
    L->>F: AppendEntries
    F->>F: append to log, fsync
    F-->>L: acknowledge
    L->>L: a majority has it, so commit and apply
    L-->>C: ok
```

A `get` writes nothing. The leader notes how far it has committed and asks the other nodes whether it still leads. Once a majority says yes, it reads its map. A leader that has been cut off from the majority never gets that answer, so it gives none rather than a stale one. All reads that are waiting share one question. A read that arrives while a question is out waits for the next one, because an older answer proves nothing about it.

| Package | What it does |
|---|---|
| [`internal/raft`](internal/raft) | Leader election, log replication, membership changes, leadership transfer |
| [`internal/server`](internal/server) | One event loop per node. Batches waiting writes into one `fsync`, and waiting reads into one question to the followers |
| [`internal/storage`](internal/storage) | Length-prefixed, CRC32-checked, fsynced log and snapshots |
| [`internal/transport`](internal/transport) | `net/rpc` between nodes, with switches to block peers and drop messages |
| [`internal/fsm`](internal/fsm) | The map that committed entries are applied to |
| [`internal/testsim`](internal/testsim) | Seeded, virtual-clock cluster simulator |
| [`internal/checker`](internal/checker) | Linearizability checker |
| [`cmd/quorum`](cmd/quorum) | The command line |
| [`dashboard`](dashboard) | Separate Go module and web page. No Raft code changed for it |

Also in the store: membership changes by joint consensus, new nodes that can join as learners first, leadership transfer, and log compaction (off by default, turned on with `quorum serve -snapshot-threshold 1000`).

The design and the choices with a real alternative are in [docs/DESIGN.md](docs/DESIGN.md) and [docs/DECISIONS.md](docs/DECISIONS.md).

## How it was tested

"Linearizable" means the answers could have come from one copy of the data, handling one request at a time, in an order that respects real time. `internal/checker` records what concurrent clients saw and searches for such an order.

| Test | Result | When it runs |
|---|---|---|
| `go test ./... -race` | 144 top-level tests pass, 0 fail. 6 more need a flag and were skipped | Every pull request and push to main |
| 3 nodes, one cut off mid-run | 25 schedules, 3,003 operations, 0 violations | Every pull request and push to main |
| Membership changes during a partition | 15 schedules, 2,410 operations, 0 violations | Every pull request and push to main |
| Log compaction on | 10 schedules, 1,201 operations, 0 violations | Every pull request and push to main |
| Soak: 3 and 5 nodes, random partitions, lossy network, nodes stopped and restarted (no power cuts) | 200 schedules, 48,139 operations, 0 violations | Nightly. Figures from a run started by hand on 24 December 2026 |
| A node stopped and restarted while a membership change is in flight | 40 schedules, 6,400 operations, 0 violations | Nightly. Figures from a run started by hand on 24 December 2026 |
| [Crash simulator](#snapshots-and-power-cuts): power cuts and process crashes between disk operations | 20,000 schedules, 366,951 power cuts, 157,291 process crashes, 0 violations. A run of 200,000 also had 0 | Every pull request and push to main; 200,000 nightly |
| The same with failing disk operations, and with seven machines | 180,000 schedules, 0 violations. Run by hand on 24 December 2026 | 20,000 of each kind on every pull request and push to main |
| Torn log | The log is cut at every byte offset. Recovery always gives a clean prefix | Every pull request and push to main |
| Dashboard | 24 Go tests (with Postgres) and 16 web tests pass | Every pull request and push to main |

The simulator counts come from fixed seeds, so they change whenever the code or the simulator does. The operation counts in rows 2 to 4 were measured on Linux on 23 December 2026. In the runs inspected, the node cut off in the 3-node test was a follower, so that test does not cover leader failure. The soak stops nodes at random, leaders included.

The nightly workflow is not always green. It failed on 5 of its last 40 runs up to 22 December 2026. The latest was a test in the repeated suite that assumed the leader would not change. It was fixed the same day. See [docs/BUGS.md](docs/BUGS.md).

CI also runs `gofmt`, `go vet`, a build and a command line smoke test.

The checker was later extracted into [lincheck](lincheck/), which runs the same kind of search against etcd, Consul and Redis.

### The hard part

The hard part was making "linearizable" something a test can fail. Building the checker turned up three bugs, one in the checker and two in the store. Building a crash simulator later turned up six more, and a review of that work found five.

1. **The checker.** Two operations with the same timestamp each looked like they had to go first. The search then found no valid order where one existed.
2. **Stale reads.** A leader cut off from the majority kept answering reads from old data. A read now waits until a majority confirms, after the read arrived, that the leader still leads.
3. **A lost write reported as success.** Waiting callers were keyed only by log index, and Raft reuses indices. Each waiting call now remembers its term too.

[docs/BUGS.md](docs/BUGS.md) has twenty-one write-ups with the cause and how each was caught. Bugs 2, 3, 9 to 15, 18 and 19 are the serious store bugs. Most of the others are mistakes in the checker, the test harnesses and the tests, which matter because they decide what a green run means.

<details>
<summary>The seven milestones, all done</summary>

| Milestone | What was built |
|---|---|
| M1 | The pure Raft core: election, replication and the three safety rules, including current-term-only commitment |
| M2 | A seeded network simulator with drop, duplicate, delay, partition and heal |
| M3 | A durable log with torn-tail recovery, the same record shape as [strata](https://github.com/martin-k-m/strata)'s write-ahead log |
| M4 | Real TCP transport and the `quorum` binary |
| M5 | Fault injection on the real network path |
| M6 | The linearizability checker, and the read barrier it forced |
| M7 | Membership changes by joint consensus |

The plan is in [docs/DESIGN.md](docs/DESIGN.md) section 8. Using `strata` as the storage engine was dropped on purpose; section 10.4 says why.

</details>

## Snapshots and power cuts

With compaction on, a node writes its key-value map to a snapshot every N applied entries and drops the log entries the snapshot covers. A follower that needs a dropped entry is sent the snapshot.

![Disk use and restart load time with and without compaction](docs/img/compaction.svg)

After 50,500 writes of 256 bytes over 200 keys, one node held 14.9 MB without compaction and 237 KB with a snapshot every 1,000 entries. Loading it back from disk took 46 ms against 0.8 ms. That includes writing the log back over itself, which every start does. The compacted size depends on how far past the last snapshot the run stops: across the four points in the figure it was between 94 KB and 237 KB. This is one node on Linux (WSL2), measured on 24 December 2026, and load time only, without the election that follows a restart. `python3 bench/compaction.py` measures again.

Both steps delete history, so they are tested with a simulator that runs the real server, storage and Raft code on a fake clock, network and disk. It loses power between disk operations, including at each of the ten steps of installing a snapshot. Building it turned up six bugs that the earlier tests had passed, among them a leader counting a follower that did not hold the entry ([docs/BUGS.md](docs/BUGS.md) §9 to §14). [EXPLAIN.md](EXPLAIN.md) says how it works. The simulator and these fixes were built with Claude Code.

```sh
go test ./internal/server/ -run TestSim -v -quorum.sim.seeds=20000   # prints what it ran
python3 tools/planted_bugs.py                                        # puts bugs back, one at a time
```

## Performance

The write path is limited by `fsync`: a CPU profile of the write path without batching puts 82% of samples in that one call. Batching the waiting writes into a single sync gave this on 3 nodes:

| Concurrent clients | Writes per second | Median latency |
|---:|---:|---:|
| 1 | 728 | 1.31 ms |
| 4 | 1,006 | 3.84 ms |
| 16 | 2,892 | 5.17 ms |
| 64 | 7,623 | 6.86 ms |

At 64 clients, the same harness without batching did 849 writes per second at a median of 73 ms.

Reads used to commit one empty log entry each, with its own `fsync`. Now they use batched `ReadIndex`: one round of messages answers every read that is waiting. `go run ./cmd/demo` before and after, 3 nodes on loopback on one laptop, median of three alternating runs:

| Clients reading | Before | After | Median latency before | After |
|---:|---:|---:|---:|---:|
| 1 | 302 reads/s | 1,532 reads/s | 2.9 ms | 0.5 ms |
| 16 | 594 reads/s | 15,801 reads/s | 26.0 ms | 0.9 ms |
| 64 | 525 reads/s | 36,703 reads/s | 115.0 ms | 1.6 ms |

Much of that gain is batching, which writes already had: they did 8,341 per second at 64 clients in the same runs. The rest is not touching the disk.

The write numbers were measured with all nodes in one process on one Windows machine, over loopback, so there is no real network delay. They use a 10 ms tick; `quorum serve` defaults to 100 ms, so elections take about 1 to 2 seconds there. Method and full tables: [docs/BENCHMARKS.md](docs/BENCHMARKS.md). Run them with [`bench/run.sh`](bench) or `bench\run.ps1`.

## Open bugs

Found by a test pass on 24 December 2026. Each is still on `main`. All were reproduced in tests on a simulated disk or network, or over local sockets, not on failing hardware.

| Bug | Fix |
|---|---|
| One read error while a node starts is taken for a torn log, and the rest of the log is deleted | In [PR 24](https://github.com/martin-k-m/mkm-raft/pull/24), not merged |
| After a failed `fsync` and a restart, a node can acknowledge what is not on disk, and can vote twice in one term | In [PR 24](https://github.com/martin-k-m/mkm-raft/pull/24), not merged |
| A snapshot that takes longer than an election timeout never installs | In [PR 24](https://github.com/martin-k-m/mkm-raft/pull/24), not merged |
| A paused peer makes the leader queue messages without limit | In [PR 24](https://github.com/martin-k-m/mkm-raft/pull/24), not merged |
| Concurrent first sends to a peer leak connections | In [PR 24](https://github.com/martin-k-m/mkm-raft/pull/24), not merged |
| A node that rejoins with an empty disk under its old id can overwrite committed entries | Use a new id. The code cannot check this |

## Limits

- Single-key operations only. No transactions and no sharding: one Raft group, one keyspace.
- Every `get` waits for one round trip to a majority. There is no lease read and no follower read.
- Replication is not pipelined.
- The peer protocol is `net/rpc` over plain TCP with no TLS and no authentication. Run it only on a network you control. See [SECURITY.md](SECURITY.md).
- A write sent to a leader that then loses its majority waits until that node hears from the cluster again or stops. A read is refused once the leader steps down, after one to two election timeouts. The command line does not set a timeout.
- Writes may stop during a rolling upgrade from a version without pre-vote. Such a node does not ignore a pre-vote: it moves to the higher term first, then does not answer. While a majority runs the old version, an upgraded node cannot be elected, and even one old node can block a three node cluster while the third node is down.
- The command line does not follow the leader hint. You retry.
- Recovery rewrites the log in place. A drive that destroys a sector when power fails in the middle of a write can therefore lose acknowledged data.
- On Windows, compaction relies on a rename that is not made durable.
- A leader that hears from no majority for one to two election timeouts steps down, so a very bad network leaves it without a leader more of the time than before: with three nodes from about 40% of messages lost, with five from about 50%. See [docs/DECISIONS.md](docs/DECISIONS.md) §10.
- Log compaction is off by default. Without `-snapshot-threshold`, the log grows without bound and a restart replays all of it.
- A snapshot travels to a follower in one message. Log entries travel in pieces of at most 1 MB, one at a time.
- The election timeout has to be several times the slowest disk sync, since a vote takes a few of them. With timeouts of 100 to 200 ms and syncs slowed to 60 ms, a test cluster kept holding elections. The default is 1 to 2 seconds.
- A node removed from the cluster that misses the news keeps asking whether it would win an election. The others ignore it. A request already waiting on such a node waits until it hears or stops.
- A node that lost its disk must come back under a new id. Under its old id it has forgotten its votes and entries, and together with a node that was cut off all along it can overwrite committed entries. Nothing in the code checks this.
- The crash simulator's disk is a model of what POSIX promises, with reads, writes, fsyncs and renames that can also fail. It does not model bit rot, and it replaces the network layer. On Windows, directories cannot be fsynced.
- The evidence for linearizability is many checked random histories, not a proof. It means no violation has been found, not that none exists.
- This is a from-scratch implementation of Raft, not a competitor to etcd. The latest release is [v0.1.0](https://github.com/martin-k-m/mkm-raft/releases/tag/v0.1.0). Since then `main` has gained the dashboard and the fixes in [docs/BUGS.md](docs/BUGS.md) §9 to §27, which v0.1.0 does not have.

## Related

[strata](https://github.com/martin-k-m/strata) is a storage engine that keeps data correct on one machine. mkm-raft is about making a cluster agree.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). The most useful bug report is a failing seed from the linearizability checker.

## License

[MIT](LICENSE).
