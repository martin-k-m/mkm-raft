# mkm-raft

A key-value store in Go that keeps the same data on 3 or 5 nodes using the Raft consensus algorithm. It does `get`, `put` and `delete` on single keys. It was built with Claude Code. It is a study project, not a competitor to etcd.

The project used to be named quorum. The command, the Go module and the dashboard page still use that name.

[![CI](https://github.com/martin-k-m/mkm-raft/actions/workflows/ci.yml/badge.svg)](https://github.com/martin-k-m/mkm-raft/actions/workflows/ci.yml)

**How it was tested** (`main` at `ed39f3b`, 25 December 2026):

- A crash simulator runs the real server, storage and Raft code on a fake clock, network and disk. 200,000 schedules, 3,500,270 power cuts and 1,498,287 process crashes, 0 violations.
- A soak runs real sockets with partitions, message loss and node restarts. 200 schedules, 48,097 operations, 0 linearizability violations. It never cuts power.
- [All results](#how-it-was-tested).

**Limits:** this means no violation was found, not that none exists. There are [open bugs](#open-bugs) that lose data. No real power cut or real network was tested. One Raft group, no TLS, no authentication. [All limits](#limits).

## Two-minute demo

You need Go 1.24 or newer. CI runs the demo on Linux.

```sh
git clone https://github.com/martin-k-m/mkm-raft && cd mkm-raft
go run ./cmd/demo
```

It took **46 seconds** for clone, build and run together, with an empty Go build cache (25 December 2026, `ed39f3b`, Go 1.26.8, a Core Ultra 9 285H laptop under WSL2). Your time depends on your network and disk.

Run it on an idle machine. On 25 December 2026, on the same laptop while it was heavily loaded (load about 40), the demo gave up three times: no leader after 20 s, no answer from a node in 3 s, and too few writes acknowledged in a minute. It passed once the machine was quiet.

It starts three nodes as separate processes, kills the leader while clients write, restarts it, and reads every acknowledged write back from it. Look for these lines (from that run):

```
3 nodes running as 3 processes, snapshot every 1000 entries. Node 3 leads.
kill -9 node 3 (the leader) while 8 clients write
failover: 933.6 ms until a write was acknowledged again (node 2 leads)
restart node 3: it missed at least 1502 writes, so it needs a snapshot from the leader
node 3 caught up and took the lead back in 105.5 ms
read 1818 acknowledged writes back from node 3: 0 lost, 0 wrong
```

1. **failover**: the other two nodes elect a new leader. About 1 to 2 seconds is expected with the default 100 ms tick.
2. **snapshot**: the restarted node is too far behind for the log alone, so the leader sends its state.
3. **0 lost, 0 wrong**: the point of the demo. Then it measures speed and removes its processes and data.

The kill stops a process, not the disk, so this is not a power cut test. That is what the [crash simulator](#snapshots-and-power-cuts) is for.

<img src="docs/img/dashboard.png" width="640" alt="The cluster dashboard: node 3 is stopped, node 2 leads term 2, and a write has committed on the two remaining nodes">

*The dashboard after stopping the leader. The other two nodes elected a new one, and the next write still committed.*

## Quick start

### The dashboard

With Docker:

```sh
docker compose up --build   # then open http://localhost:8080
```

This starts a three-node cluster you can write to, and whose nodes you can stop and start while you watch the elections. The page is React and TypeScript on a small Go API, with the history in Postgres. Details: [dashboard/README.md](dashboard/README.md).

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

To stop the three nodes, run `kill %1 %2 %3` in the same terminal. Their logs stay in `data1`, `data2` and `data3`. Delete those folders to start again with an empty store.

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
| [`dashboard`](dashboard) | Separate Go module and web page |
| [`lincheck`](lincheck) | The checker as a separate tool for other systems, through a small adapter |

Also in the store: membership changes by joint consensus, new nodes that can join as learners first, leadership transfer, and log compaction (off by default, turned on with `quorum serve -snapshot-threshold 1000`).

The design and the choices with a real alternative are in [docs/DESIGN.md](docs/DESIGN.md) and [docs/DECISIONS.md](docs/DECISIONS.md).

## How it was tested

"Linearizable" means the answers could have come from one copy of the data, handling one request at a time, in an order that respects real time. `internal/checker` records what concurrent clients saw and searches for such an order.

| Test | Result on `ed39f3b` | When it runs |
|---|---|---|
| `go test ./... -race` | 195 top-level tests pass, 0 fail, counted on `c27749a`. 9 more are skipped, most because they need a flag | Every pull request and push to main |
| 3 nodes, one cut off mid-run | 25 schedules, 3,000 operations, 0 violations | Every pull request and push to main |
| Membership changes during a partition | 15 schedules, 2,400 operations, 0 violations | Every pull request and push to main |
| Log compaction on | 10 schedules, 1,200 operations, 0 violations | Every pull request and push to main |
| Soak: 3 and 5 nodes, random partitions, lossy network, nodes stopped and restarted (no power cuts) | 200 schedules, 48,097 operations, 0 violations | Nightly |
| A node stopped and restarted while a membership change is in flight | 40 schedules, 6,400 operations, 0 violations | Nightly |
| [Crash simulator](#snapshots-and-power-cuts): power cuts and process crashes between disk operations | 20,000 schedules, 350,062 power cuts, 149,816 process crashes, 0 violations | Every pull request and push to main |
| The same, longer | 200,000 schedules, 0 violations | Nightly |
| The same with failing disk operations, with seven machines, and with both | 20,000 each, 0 violations. A fourth kind, with small messages, ran 5,000 | Every pull request and push to main |
| Torn log | The log is cut at every byte of every record. Recovery gives a clean prefix | Every pull request and push to main |
| Dashboard | 24 Go tests (with Postgres) and 16 web tests pass | Every pull request and push to main |

The nightly figures are from the [run of 25 December 2026](https://github.com/martin-k-m/mkm-raft/actions/runs/51774026525). The simulator counts come from fixed seeds, so they change whenever the code or the simulator does. In the runs inspected on 23 December, the node cut off in the 3-node test was a follower, so do not count on that test to cover leader failure. The soak stops nodes at random, leaders included.

The nightly workflow has not always been green. On 22 December 2026 it failed when a test write lost its leader during an election. [docs/BUGS.md](docs/BUGS.md) §8 describes this class of test failure.

On 25 December 2026 a review found that the checker accepted an empty value in answer to a read of a value that was not empty. All results in the table are from before that was fixed. The linearizability tests, the soak and the simulator were run again with the fixed checker on the same day, on a laptop, and found 0 violations. See [docs/BUGS.md](docs/BUGS.md) §30.

CI also runs `gofmt`, `go vet`, a build, a command line smoke test and a short demo.

The checker was later extracted into [lincheck](lincheck/), which runs the same kind of search against other systems, such as etcd, Consul and Redis. Its `RESULTS-*.md` files record those runs.

### The hard part

The hard part was making "linearizable" something a test can fail. Building the checker turned up three bugs, one in the checker and two in the store. Building a crash simulator later turned up six more, and a review of that work found five.

1. **The checker.** Two operations with the same timestamp each looked like they had to go first. The search then found no valid order where one existed.
2. **Stale reads.** A leader cut off from the majority kept answering reads from old data. A read now waits until a majority confirms, after the read arrived, that the leader still leads.
3. **A lost write reported as success.** Waiting callers were keyed only by log index, and Raft reuses indices. Each waiting call now remembers its term too.

[docs/BUGS.md](docs/BUGS.md) has a write-up of each bug with the cause and how it was caught. Some are bugs in the store. Others are mistakes in the checker and the tests, which matter because they decide what a green run means.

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

With compaction on, a node writes its key-value map to a snapshot every N applied entries and drops the log entries the snapshot covers, except for the last N. A follower that needs a dropped entry is sent the snapshot. One that is less far behind is sent entries ([docs/TRAILING-ENTRIES.md](docs/TRAILING-ENTRIES.md)). `-snapshot-trailing` changes how many are kept.

![Disk use and restart load time with and without compaction](docs/img/compaction.svg)

The figure and the numbers here are from before those last N entries were kept, so a compacted log is now larger. After 50,500 writes of 256 bytes over 200 keys from 64 clients, one node held 18.4 MB without compaction and 111 KB with a snapshot every 1,000 entries. Loading it back from disk took 182 ms against 7.6 ms. That includes writing the log again to a new file, which every start does. The compacted size depends on how far past the last snapshot the run stops: across the four points in the figure it was between 111 KB and 410 KB. This is one node on Linux (WSL2), measured on 27 December 2026 on a laptop that was busy with other work, so the times are rough. It is load time only, without the election that follows a restart. `python3 bench/compaction.py` measures again.

Each write fills whole blocks of 4,096 bytes, so that a power cut during it cannot damage an older one. With one client that costs much more space than with 64, because every write is then alone in its block: 20,000 writes of 256 bytes took 81.9 MB instead of 5.9 MB. The next restart or compaction drops the filling, unless that start had no room for a second copy. Compaction is off by default, so one small write a second now grows the log by about 354 MB a day, against about 11 MB before. Set `-snapshot-threshold` to keep it small. [docs/DECISIONS.md](docs/DECISIONS.md) §11 has the costs.

Both steps delete history, so they are tested with a simulator that runs the real server, storage and Raft code on a fake clock, network and disk. It loses power between disk operations, including at each of the ten steps of installing a snapshot. Building it turned up six bugs that the earlier tests had passed, among them a leader counting a follower that did not hold the entry ([docs/BUGS.md](docs/BUGS.md) §9 to §14). [EXPLAIN.md](EXPLAIN.md) says how it works. `python3 tools/planted_bugs.py` puts 50 known bugs back, one at a time, to check that something notices. In CI on `ed39f3b`, when there were 45, the simulator caught 23, only a unit test caught the other 22, and none was missed.

```sh
go test ./internal/server/ -run TestSim -v -count=1 -timeout 25m -quorum.sim.seeds=20000   # prints what it ran
python3 tools/planted_bugs.py                                                              # puts bugs back, one at a time
```

Both are slow. In CI on 27 December 2026 the first took 7 minutes and the second 15. Keep `-timeout`: without it `go test` gives up after 10 minutes.

## Performance

One laptop, all nodes on loopback. No real network. Treat these as this machine's numbers, not the store's.

`go run ./cmd/demo` at 64 clients, two runs on `ed39f3b` on 25 December 2026, on a laptop that was in use: 5,676 and 4,400 writes per second, 21,264 and 19,463 reads per second. Runs on 23 December on the same laptop were faster: 7,816 writes and 36,703 reads per second (median of three).

Waiting writes share one `fsync`. In an older test (August 2026, all nodes in one process on Windows), 64 clients went from 849 writes per second to 7,623 with batching, and a CPU profile without batching put 82% of samples in the `fsync`.

Reads used to commit one empty log entry each, with its own `fsync`. Now they use batched `ReadIndex`: one round of messages answers every read that is waiting. `go run ./cmd/demo` before and after, 3 nodes on loopback on one laptop, median of three alternating runs:

| Clients reading | Before | After | Median latency before | After |
|---:|---:|---:|---:|---:|
| 1 | 302 reads/s | 1,532 reads/s | 2.9 ms | 0.5 ms |
| 16 | 594 reads/s | 15,801 reads/s | 26.0 ms | 0.9 ms |
| 64 | 525 reads/s | 36,703 reads/s | 115.0 ms | 1.6 ms |

Much of that gain is batching, which writes already had. The rest is not touching the disk.

Method and full tables: [docs/BENCHMARKS.md](docs/BENCHMARKS.md). Run them with [`bench/run.sh`](bench) or `bench\run.ps1`.

## Open bugs

Found by test passes and reviews on 24 and 25 December 2026. Still open on `main`. They were found on a simulated disk or network, or over local sockets, not on failing hardware.

| Bug | State |
|---|---|
| A node that rejoins with an empty disk under its old id can overwrite committed entries, if a node that never heard of its old disk hears from it first | Use a new id. A node that did hear of the old disk finds the wiped one out: it ignores it, and the wiped node stops ([docs/BUGS.md](docs/BUGS.md) §38) |
| A damaged byte in the last write of a log looks like a crash in the middle of that write. Recovery cuts it, also if it was acknowledged | The node still starts. It logs a warning and saves the bytes beside the log. Damage before the last write now stops the start, and the log is left alone ([docs/BUGS.md](docs/BUGS.md) §37) |

## Limits

- Single-key operations only. No transactions and no sharding: one Raft group, one keyspace.
- The lock that keeps a second node off a data directory needs `flock`, or Windows. On Solaris, AIX, Plan 9 and other systems without it, a second node on the same directory is not refused, so acknowledged writes can be lost there.
- Every `get` waits for one round trip to a majority. There is no lease read and no follower read.
- Replication is not pipelined.
- A membership change needs a majority of the new voters to be running. The leader refuses a voter it has no address for, but not one that is down, and until a majority of them starts, nothing commits.
- The peer protocol is `net/rpc` over plain TCP with no TLS and no authentication. Run it only on a network you control. See [SECURITY.md](SECURITY.md).
- A write sent to a leader that then loses its majority waits until that node hears from the cluster again or stops. A read is refused once the leader steps down, after one to two election timeouts. The command line does not set a timeout.
- Writes may stop during a rolling upgrade from a version without pre-vote. Such a node does not ignore a pre-vote: it moves to the higher term first, then does not answer. While a majority runs the old version, an upgraded node cannot be elected, and even one old node can block a three node cluster while the third node is down.
- The command line does not follow the leader hint. You retry.
- A node with a damaged log does not repair itself from the others. It refuses to start, and somebody has to restore the file or replace the node by one with a new id.
- Each write to the log takes at least 4,096 bytes until the next restart or compaction. An entry of 100 bytes written alone used to take 130. Set `-snapshot-threshold` if few clients write a lot.
- A drive that destroys the block it is writing when power fails can still lose acknowledged data if a restart found no room for a second copy of the log, or if it destroys more than 4,096 bytes. This was tested on a model of such a drive, not on a real one ([docs/BUGS.md](docs/BUGS.md) §39).
- A start writes a second copy of the log and needs the free space for it. Without the space it starts anyway, writes over the log in place, and logs a warning.
- There are no client session IDs. After a timeout or an error, a `put` or `delete` may or may not have happened, and sending it again can overwrite a newer write.
- A leader that hears from no majority for one to two election timeouts steps down, so a very bad network leaves it without a leader more of the time than before: with three nodes from about 40% of messages lost, with five from about 50%. See [docs/DECISIONS.md](docs/DECISIONS.md) §10.
- Log compaction is off by default. Without `-snapshot-threshold`, the log grows without bound and a restart replays all of it.
- A snapshot travels to a follower in one message. Log entries travel in pieces of at most 1 MB, one at a time. A large message is given up and sent again after 10 seconds plus its size at 64 KB/s, so a large snapshot cannot cross a slower link, and a connection that dies during one is noticed only then.
- The election timeout has to be several times the slowest disk sync, since a vote takes a few of them. With timeouts of 100 to 200 ms and syncs slowed to 60 ms, a test cluster kept holding elections. The default is 1 to 2 seconds.
- A node removed from the cluster that misses the news hears it when it next asks the leader for a vote. It does not hear if it cannot reach the leader, does not know the leader because that was added later, runs a version without pre-vote, last heard that it or the current leader was a learner, was wiped and restarted under its old id, or is in a newer term than the leader. Then the others ignore it, and a request already waiting on it can wait until it stops.
- A node that lost its disk must come back under a new id. Under its old id it has forgotten its votes and entries, so the other nodes ignore it and it stops with an error. They know it by a random number that each disk gets on its first start. A cluster in which some nodes run an older version, or have never heard of the old disk, is not fully protected.
- The crash simulator's disk is a model of what POSIX promises, with reads, writes, fsyncs and renames that can also fail. It does not model bit rot, and it replaces the network layer. On Windows, directories cannot be fsynced: renames ask the system to write them through instead, and the name of a newly created log file or data directory is not explicitly made durable. No real power cut was tested.
- The evidence for linearizability is many checked random histories, not a proof. It means no violation has been found, not that none exists.
- The latest release is [v0.1.0](https://github.com/martin-k-m/mkm-raft/releases/tag/v0.1.0). Since then `main` has gained the dashboard and the fixes in [docs/BUGS.md](docs/BUGS.md) §9 onward, which v0.1.0 does not have.

## Related

[strata](https://github.com/martin-k-m/strata) is a storage engine that keeps data correct on one machine. mkm-raft is about making a cluster agree.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). The most useful bug report is a failing seed from the linearizability checker.

## License

[MIT](LICENSE).
