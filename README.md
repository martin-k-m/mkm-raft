# mkm-raft

**A key-value store in Go that copies every write across 3 or 5 nodes with the Raft consensus algorithm, written from the protocol up.** It offers `get`, `put` and `delete` on single keys, and a live dashboard where you can stop the leader and watch an election.

The project used to be named quorum. The command, the Go module and the dashboard page still use that name.

[![CI](https://github.com/martin-k-m/mkm-raft/actions/workflows/ci.yml/badge.svg)](https://github.com/martin-k-m/mkm-raft/actions/workflows/ci.yml)

**Known bugs:** `main` has safety and data-loss bugs that these tests did not catch, and one malformed command sent to the RPC port stops every node. Fixes are in draft PRs [19](https://github.com/martin-k-m/mkm-raft/pull/19), [20](https://github.com/martin-k-m/mkm-raft/pull/20) and [21](https://github.com/martin-k-m/mkm-raft/pull/21), not merged. [Test results](#how-it-was-tested).

<img src="docs/img/dashboard.png" width="640" alt="The cluster dashboard: node 3 is stopped, node 2 leads term 2, and a write has committed on the two remaining nodes">

*The dashboard after stopping the leader. The other two nodes elected a new one, and the next write still committed.*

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

A `get` takes the same path. The leader commits an empty entry first and only then reads its map. A leader that has been cut off from the majority can never commit that entry, so it gives no answer rather than a stale one. The price is one replication round trip per read.

| Package | What it does |
|---|---|
| [`internal/raft`](internal/raft) | Leader election, log replication, membership changes, leadership transfer |
| [`internal/server`](internal/server) | One event loop per node. Batches waiting writes into one `fsync`. Read barrier |
| [`internal/storage`](internal/storage) | Length-prefixed, CRC32-checked, fsynced log and snapshots |
| [`internal/transport`](internal/transport) | `net/rpc` between nodes, with switches to block peers and drop messages |
| [`internal/fsm`](internal/fsm) | The map that committed entries are applied to |
| [`internal/testsim`](internal/testsim) | Seeded, virtual-clock cluster simulator |
| [`internal/checker`](internal/checker) | Linearizability checker |
| [`cmd/quorum`](cmd/quorum) | The command line |
| [`dashboard`](dashboard) | Separate Go module and web page. No Raft code changed for it |

Also in the store: membership changes by joint consensus, new nodes that can join as learners first, leadership transfer, and log compaction (off by default).

The design and the choices with a real alternative are in [docs/DESIGN.md](docs/DESIGN.md) and [docs/DECISIONS.md](docs/DECISIONS.md).

## How it was tested

"Linearizable" means the answers could have come from one copy of the data, handling one request at a time, in an order that respects real time. `internal/checker` records what concurrent clients saw and searches for such an order.

| Test | Result | When it runs |
|---|---|---|
| `go test ./... -race` | 108 top-level tests pass, 0 fail. 5 more need a flag and were skipped | Every pull request and push to main |
| 3 nodes, one cut off mid-run | Passes in CI. No counts quoted until PRs 19 and 20 merge | Every pull request and push to main |
| Membership changes during a partition | Passes in CI. No counts quoted until PRs 19 and 20 merge | Every pull request and push to main |
| Log compaction on | Passes in CI. No counts quoted until PRs 19 and 20 merge | Every pull request and push to main |
| Soak: 3 and 5 nodes, random partitions, lossy network, crash and restart | Passes in CI. No counts quoted until PRs 19 and 20 merge | Nightly. Figures from 22 December 2026 |
| Crash while a membership change is in flight | Passes in CI. No counts quoted until PRs 19 and 20 merge | Nightly. Figures from 22 December 2026 |
| Torn log | The log is cut at every byte offset. Recovery always gives a clean prefix | Every pull request and push to main |
| Dashboard | 24 Go tests (with Postgres) and 16 web tests pass | Every pull request and push to main |

These tests never cut power and did not catch the known bugs above. In the runs inspected, the node cut off in the 3-node test was a follower, so that test does not cover leader failure. The soak crashes nodes at random, leaders included.

The nightly workflow is not always green. It failed on 5 of its last 40 runs up to 22 December 2026. The latest was a test in the repeated suite that assumed the leader would not change. It was fixed the same day. See [docs/BUGS.md](docs/BUGS.md).

CI also runs `gofmt`, `go vet`, a build and a command line smoke test.

The checker was later extracted into [lincheck](lincheck/), which runs the same kind of search against etcd, Consul and Redis.

### The hard part

The hard part was making "linearizable" something a test can fail. Building the checker turned up three bugs, one in the checker and two in the store.

1. **The checker.** Two operations with the same timestamp each looked like they had to go first. The search then found no valid order where one existed.
2. **Stale reads.** A leader cut off from the majority kept answering reads from old data. Reads now commit a barrier entry first.
3. **A lost write reported as success.** Waiting callers were keyed only by log index, and Raft reuses indices. Each waiting call now remembers its term too.

[docs/BUGS.md](docs/BUGS.md) has eight write-ups with the cause, how each was caught and the test that pins it. Bugs 2 and 3 are the serious store bugs. The rest are mostly mistakes in the checker, the test harnesses and the tests, which matter because they decide what a green run means.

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

## Performance

The write path is limited by `fsync`: a CPU profile of the write path without batching puts 82% of samples in that one call. Batching the waiting writes into a single sync gave this on 3 nodes:

| Concurrent clients | Writes per second | Median latency |
|---:|---:|---:|
| 1 | 728 | 1.31 ms |
| 4 | 1,006 | 3.84 ms |
| 16 | 2,892 | 5.17 ms |
| 64 | 7,623 | 6.86 ms |

At 64 clients, the same harness without batching did 849 writes per second at a median of 73 ms.

These were measured with all nodes in one process on one Windows machine, over loopback, so there is no real network delay. They use a 10 ms tick; `quorum serve` defaults to 100 ms, so elections take about 1 to 2 seconds there. Method and full tables: [docs/BENCHMARKS.md](docs/BENCHMARKS.md). Run them with [`bench/run.sh`](bench) or `bench\run.ps1`.

## Limits

- Single-key operations only. No transactions and no sharding: one Raft group, one keyspace.
- Every `get` costs a replication round trip and a log entry. There is no lease read and no follower read.
- Replication is not pipelined.
- The peer protocol is `net/rpc` over plain TCP with no TLS and no authentication. Run it only on a network you control. See [SECURITY.md](SECURITY.md).
- A request sent to a leader that has lost its majority waits until the majority returns or the node stops. The command line does not set a timeout.
- The command line does not follow the leader hint. You retry.
- No pre-vote and no check-quorum. A cut-off leader keeps calling itself leader, though its writes do not commit.
- Log compaction is off by default and `quorum serve` has no flag to turn it on, so its log grows without bound and a restart replays all of it. The library setting is `SnapshotThreshold`.
- The evidence for linearizability is many checked random histories, not a proof. It means no violation has been found, not that none exists.
- This is a from-scratch implementation of Raft, not a competitor to etcd. The latest release is [v0.1.0](https://github.com/martin-k-m/mkm-raft/releases/tag/v0.1.0). Since then `main` has gained the dashboard, test fixes and README changes. The store's non-test code is unchanged.

## Related

[strata](https://github.com/martin-k-m/strata) is a storage engine that keeps data correct on one machine. mkm-raft is about making a cluster agree.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). The most useful bug report is a failing seed from the linearizability checker.

## License

[MIT](LICENSE).
