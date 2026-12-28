# Decisions

The choices in `quorum` that had a real alternative, and why the alternative
lost. Each of these was a fork in the road, not a default. Where a
decision costs something, the cost is stated rather than left for a reader to
discover.

Design rationale for the protocol itself lives in [DESIGN.md](DESIGN.md); this
file is the shorter list of things that could reasonably have been done differently.

---

## 1. One Raft group, not a sharded key space

`quorum` runs a single Raft group covering the entire key space. Every write
in the system goes through one leader and one log.

The alternative was sharding: hash the key space into N ranges, run an
independent Raft group per range, and get N times the write throughput because
N leaders commit in parallel. That is what a production system does, and the
throughput ceiling in [BENCHMARKS.md](BENCHMARKS.md) — roughly 600 writes/s,
flat regardless of client concurrency — is exactly the ceiling sharding exists
to raise.

It lost because sharding is a different project. The interesting problems in a
sharded store are range splitting, rebalancing, and cross-shard atomicity, and
none of them teach you anything about consensus; they sit on top of a consensus
layer you must already have working. Building N copies of a Raft group
not yet proven correct would have multiplied the surface area of the thing
actually being demonstrated. The cost is a hard throughput ceiling and
the fact that one slow key can block every other key.

## 2. Log compaction, off by default, with the threshold in the caller's hands

This used to be the largest known gap: the log grew without bound and restart
time grew linearly with every write ever performed. It is now built. The
decisions worth recording are the ones inside it, because the shape of a
snapshot is not obvious and three of these could have gone the other way.

**The offset lives in the log's sentinel, not in a separate field.** `raftLog`
already kept a dummy entry at slice position 0 so a real entry's index equalled
its slice position. Compaction turns that dummy into the last entry the log
no longer holds, so the invariant becomes `index = slot + offset` and every lookup goes
through two helpers. The alternative, a `snapshotIndex` field beside the slice,
means every existing index computation is a place someone can forget to subtract.
Making the sentinel carry it means the arithmetic cannot be skipped, only done.

**The configuration travels inside the snapshot.** A node derives its membership
by scanning its log backwards for the latest configuration entry, which is what
makes a truncated tail un-apply for free (§7). A compacted log cannot be scanned
back that far. So `Compact` resets the node's `base` configuration to the one in
force at the snapshot index, and `Snapshot` carries it to any follower that
installs it. Without this a compacted node silently falls back to the bootstrap
membership and counts the wrong set of voters toward a quorum — which is not a
crash, it is a node that disagrees about who is allowed to elect a leader.

**Snapshot at the applied index, not the commit index.** They are usually equal
by the time compaction runs. But a snapshot claims to hold the state machine's
contents as of its index, and applying is what puts them there; snapshotting at
a commit index the state machine has not reached ships state that does not exist
yet. The commit index is the tempting one because it is the larger number.

**`maybeAppend` accepts a `prevIndex` below the snapshot without checking a
term.** There is no term left to check against, so this looks like a hole. It is
not: a snapshot is built only from committed entries, so every index it covers
is already agreed cluster-wide and there is nothing left to disagree about. The
follower answers with the higher of its commit index and the end of the
leader's message. It used to answer with its own last index, which claims
entries the leader never checked ([BUGS.md](BUGS.md) §9).

**The snapshot is a separate file, and the log is rewritten rather than
appended to.** Recording "everything below N is void" as one more append-only
record would have been a three-line change and would have reclaimed nothing —
every byte compaction exists to free would still be on disk. So `Compact` writes
a new log holding only the entries it keeps and renames it into place.
The snapshot must be fsynced *before* that rename: reversed, a crash between the
two loses every entry the snapshot was meant to replace.

**A few entries below the snapshot stay.** `Config.SnapshotTrailing`, by default as
many as `SnapshotThreshold`. Without them, a follower one entry behind at the moment
of a snapshot was sent the whole state. [TRAILING-ENTRIES.md](TRAILING-ENTRIES.md) has
the reasons and the cost.

**Off by default.** `Config.SnapshotThreshold` is zero unless set, which
disables compaction entirely. Every test that wants to inspect a whole log still
can, and a caller who has not thought about their working-set size gets the old
behaviour rather than a surprise. The right threshold depends on how much state
the machine holds versus how fast it is written, and this package has no way to
guess that.

Measured on one node before trailing entries were kept, 20,000 writes of 256 bytes over 200 distinct keys, median
of three runs (see [BENCHMARKS.md](BENCHMARKS.md#log-compaction)): 5,889,055
bytes of log becomes 53,862 bytes of log plus snapshot, and the log-replay half
of a restart drops from 97 ms to 10 ms. Write throughput showed no measurable
difference; run-to-run variance on this machine was larger than any gap between
the two configurations, so there is no number to report there.

What compaction had to not break is linearizability, since it discards committed
entries and reinstalls them on a node that missed them, and both are ways to
lose a write that a shorter log would not reveal. The chaos harness was re-run
with a threshold of 8, so every schedule crosses it several times: 10 schedules,
950 operations, 0 violations.

Ten rather than the twenty-five the un-compacted suite runs. Each schedule is a
fresh three-node cluster under a partition, and doubling the package's chaos
workload made the pre-existing timing-sensitive tests fail on a shared CI runner
under `-race`. The count was load, not coverage.

Still not done: a follower installing a large snapshot receives it in one
message and one `Restore`, which blocks that node's event loop for as long as
that takes. Chunking it is the standard answer and is not built.

## 3. Linearizable reads by asking a majority, not a leader lease

`Server.Get` does not simply read the state machine. A leader that has been cut
off still believes it leads, and would answer with old data. The checker caught
exactly that (see [BUGS.md](BUGS.md) §2).

The leader notes its commit index and asks every voter "am I still your leader?".
When a majority has said yes, and the leader has applied up to that index, it
answers from its map. This is `ReadIndex` from the Raft dissertation, §6.4.

**Why that is safe.** A node that answers has not moved to a newer term, so when
it answers it has not voted for a newer leader. Any newer leader needs votes from
a majority, and two majorities share a node. So no newer leader existed when the
question was sent, and nothing newer than the noted index had been committed.
There is no clock in this argument.

**What has to be right**, each with a planted bug in `tools/planted_bugs.py`:

- The question must be sent after the read arrives. A read that arrives while a
  question is out waits for the next one. This is also what batches reads.
- An answer counts only for the round it answers.
- A new leader may not know yet that older entries are committed. Its reads wait
  for the first entry of its own term.

**This replaced a log barrier.** Until 24 December 2026 every read committed an empty
log entry. That was simple and safe, and this page used to argue that `ReadIndex`
is a timing argument like a lease. That was wrong: only the lease needs a clock.
The barrier cost each read its own disk sync, so with writes batched, reads became
the slow path: 525 reads/s against 8,341 writes/s at 64 clients.

A **leader lease** would save the round trip too. It lost because it is safe only
if clocks drift within a known bound, and that is not something the checker can test.

The cost of the change: a node running the old version does not answer the question.
In a mixed cluster reads can wait until a majority runs the new version.

There is still no follower read and no stale read option.

## 4. Batching of proposals, but still no pipelining

The un-batched version of this section was the single most visible performance
finding in the project: throughput was *flat* from 1 concurrent client to 64
while latency grew almost linearly with concurrency, which is the signature of a
serialized resource. The resource was `fsync`, at 81.9% of write-path CPU
samples, once per proposal.

Batching is now built and is on by default. The event loop drains whatever is
already queued on the proposal channel, appends it as one batch, and commits it
with one log write and one `fsync`. `Storage.AppendEntries` was already variadic
and already synced once per call, so the change is in the loop, not the
durability layer.

**It never waits to fill a batch.** The drain is a `select` with a `default`,
so it takes what has arrived and commits it. Waiting for a fuller batch would
buy throughput at the cost of adding latency to a lightly loaded cluster, and
the measurements below show why that trade is unnecessary: batching already
improves latency at every concurrency level, because the queue it was competing
with is the thing it drains.

**The cap is 64, and it is a cap rather than a target.** An unbounded drain lets
one burst build an arbitrarily large write, which converts a throughput win into
a latency spike for everyone caught in it. `Config.MaxBatchSize` overrides it,
and 1 disables batching, which is how the baseline column below is reproduced.

Measured, 3-node cluster, median of three runs of 2,000 writes, both arms from
the same harness in the same session (see
[BENCHMARKS.md](BENCHMARKS.md#batching)):

| Clients | Un-batched | Batched | |
|---:|---:|---:|---|
| 1 | 694 writes/s | 728 writes/s | 1.05x |
| 4 | 866 writes/s | 1,006 writes/s | 1.16x |
| 16 | 861 writes/s | 2,892 writes/s | 3.4x |
| 64 | 849 writes/s | 7,623 writes/s | 9.0x |

Throughput now scales with offered concurrency instead of being flat, and p50
latency at 64 clients falls from 73.0 ms to 6.9 ms. Both moving in the same
direction is the expected shape, not a surprise: the old latency was queueing
behind a serialized `fsync`, so removing the serialization removes the queue.

At 1 client there is nothing to batch and the numbers are unchanged, which is
the result that says the drain is not doing anything clever behind the scenes.

The three linearizability suites all run with batching on by default now:
3,000 operations fault-injected, 1,200 with compaction also on, 2,400 across
membership changes, 0 violations in any of them.

**Pipelining is still not built.** `AppendEntries` to a follower is not sent
ahead of the previous one's acknowledgement, so a leader still waits a round
trip per follower before the next batch goes out. That is the remaining
serialization on the replication path, and it is a different mechanism from
this one: batching makes each round trip carry more, pipelining would overlap
the round trips. The measurements above are with pipelining absent.

## 5. `strata` is not the storage backend

The original M7 sketch had two halves: dynamic membership, and swapping in
[strata](https://github.com/martin-k-m/strata) as the log's storage engine.
Only the first was built.

The alternative was to do the integration. It lost on a boundary that has
nothing to do with distributed systems: `strata` is a Java storage engine and
`quorum` is a Go binary. Connecting them means a JNI bridge or a sidecar
process with an IPC hop on the path of every fsync. That difficulty is real but
it is *plumbing* difficulty, and what it buys is a durable log — which
`internal/storage` already provides, with the same length-prefixed, CRC32,
fsync, torn-tail-recovery discipline `strata` documents, and a crash-fuzz test
that truncates the log at every byte of every record and checks recovery. The genuinely
valuable version of "put a real storage engine under this" is decision §2, log
compaction, and that is a `quorum` milestone rather than a `strata`
integration. Full reasoning in [DESIGN.md](DESIGN.md) §10.4.

## 6. Joint consensus for membership changes, not single-server changes

A configuration change moves through a joint configuration in which every
decision needs a majority of *both* the old and the new voter sets, and only
then to the new configuration alone.

The alternative, and the one Raft's dissertation recommends for simplicity, is
single-server changes: add or remove one node at a time, on the argument that
the old and new majorities must overlap. It is one log entry instead of two and
needs no overlap period.

It lost because the safety argument for joint consensus is one sentence and
does not depend on how many nodes the change touches, while the single-server
argument turned out to have a genuine hole once more than one change can be in
flight, and the published fixes for it reintroduce most of the sequencing rules
joint consensus has anyway. Arbitrary reconfiguration ({1,2,3} straight to
{3,4,5}) also comes free. The cost is a second log entry per change and an
overlap window during which both quorums must be reachable.

## 7. Membership lives in consensus; addressing does not

Who is a voter is decided by the cluster and stored in the replicated log. How
to *reach* a node is local configuration passed to each server at startup, and
the Raft core never learns that an address exists.

The alternative was to put addresses in the configuration entry, so adding a
node meant announcing its address to the cluster in the same breath.

It lost because it conflates two things with different lifetimes and different
correctness requirements. Membership must be agreed or the quorum arithmetic is
unsound; an address is a deployment detail that can change without any
consensus decision at all, and putting it in the log means a node that moves
requires a consensus round to be reachable again. The cost is a stated
limitation: a node can only be added to a running cluster if the other nodes
were already started knowing how to reach it. There is no discovery mechanism.

## 8. A node being added joins as a learner first, and is promoted once it can help

This used to say a node became a voter the moment the configuration entry was
appended, with an empty log, and that the resulting availability dip was the
clearest single item of remaining work. The dip is worth restating because it is
counterintuitive: growing a 3-node cluster to 4 did not immediately improve
fault tolerance, it temporarily *reduced* it. The new configuration needs 3 of 4
to commit, and one of those 4 was a node with an empty log that could not help,
so during the catch-up window the cluster tolerated zero failures instead of
one. Never a safety cost, since joint consensus held throughout and nothing
incorrect could commit; it just might commit nothing at all for a while.

A learner is now a third kind of member: replicated to, counted in no quorum,
casting no vote. `Server.AddNode` adds the node as a learner, waits for it to
replicate, and only then proposes the voter-set change.

**Adding a learner deliberately does not use joint consensus.** Joint consensus
exists because changing the voter set changes what a majority is, and two
configurations that disagree about that can elect two leaders in one term. A
learner is in neither majority before nor after, so the quorum for every
decision is byte-identical on both sides of the entry and there is nothing for
the halves to disagree about. Promotion is an ordinary voter-set change and does
go through joint consensus, as it must.

**The split is between replication and counting, not between two node lists.**
`Configuration.All` is every voting node and answers every quorum question;
`Configuration.Replicas` adds the learners and is what the leader iterates when
it sends. Before learners there was no reason to ask those separately, and
conflating them is exactly how a learner would end up in a quorum.

**Promotion takes a tolerance, not an equality test.** "Caught up" is a
judgement call rather than a fact: the leader's last index keeps moving while
the cluster takes writes, so a strict equality test can fail forever on a busy
cluster. The caller says how many entries of lag it will accept at the moment of
promotion.

**Learners travel through the configuration entry, and the encoding stayed
backward compatible.** The learner list is appended after the existing two
rather than given a header field, so a configuration entry written before
learners existed still decodes: those payloads simply end where the learner
count would begin. A new header field would have changed the meaning of every
byte after it, and a node replaying an older log would have panicked on it.

Leadership transfer, which this section used to name as the next gap, is now
built; see §9.

## 9. Leadership transfer stops the log, and gives up after one election timeout

Removing the leader used to cost one election: it stepped down once the
configuration excluding it committed, and the survivors waited out an election
timeout before one of them campaigned. `TransferLeadership` is the graceful
version from the Raft dissertation §3.10: the leader brings the target's log up
to its own, then sends it a `TimeoutNow`, and the target starts an election it
wins because every voter sees a log at least as complete as its own. The
cluster changes leader in one term with no leaderless window.

**The leader refuses proposals while a transfer is pending.** The target is
chasing the leader's last index, and a log that keeps moving is one it may never
reach. The alternative, keeping writes flowing and sending `TimeoutNow` when the
target is "close enough", trades a bounded pause for a target that may lose the
election on the up-to-date check and leave the old leader in place with nothing
to show for it. A refused proposal is answered the same way a follower answers
one, with a leader hint, and the hint names the transferee: that is the node a
client retrying will end up at anyway. Nothing is appended and nothing is left
in doubt, which is what makes the refusal safe to retry without the reasoning
[BUGS.md](BUGS.md) §4 and §5 needed for a lost-leadership error.

**A transfer is abandoned after one election timeout.** An unreachable target
must not leave the cluster with a leader that takes no writes. The bound is the
election timeout rather than a fixed number of round trips because it is the
same failure an ordinary election has to survive, and the leader is better
placed to keep serving than to keep waiting. A membership change is a proposal
too, so `ProposeConfChange` and `AddLearner` are refused for the same window.

**`TimeoutNow` is obeyed only from the leader of the current term.** A former
leader that was replaced while its `TimeoutNow` was in flight must not be able
to pull a follower into a pointless election. The target skips the pre-vote (§10),
because the leader itself asked for this election. Its vote request needs no special
flag: only a pre-vote is refused because a leader was heard from recently.

Still not done: `TransferLeadership` returns when the request is accepted, not
when the target leads, so a caller that needs the outcome polls `Status`. And a
leader is not transferred automatically before it removes itself; the operator
runs `quorum transfer` first and the removal second.

## 10. Nodes ask before an election, and a leader without a majority steps down

Two rules from the Raft dissertation (§9.6 and §6.2). Neither is needed for safety.
They decide who may disturb the cluster, and `internal/raft/prevote.go` has both.

**Pre-vote.** A node whose election timer fires first asks the voters whether they
would vote for it. They say no if its log is older than theirs, or if they heard from
a leader within the shortest election timeout. Only a majority of yes starts an
election. Asking changes no term, so a node that was cut off comes back in the term it
left in and simply follows.

**Check-quorum.** Once per election timeout the leader checks that a majority has
answered it since the last check, a majority of both sets of voters during a
membership change. If not, it stops leading.

**Each needs the other.** Check-quorum alone replaces a leader that cannot receive, but
that node would then depose every new leader, since its own vote requests still get
out. Pre-vote alone would let such a leader keep the others quiet for ever, and make
that worse, because they refuse to help anyone replace it.

### What it changes, measured

One laptop, all nodes in one process over loopback, 10 ms tick, so an election timeout
of 100 to 190 ms. Old and new code took turns, two rounds of 20 trials each, every trial
a fresh cluster. `TestMeasureCutOffNode` says exactly what is cut and timed. Ranges are
the smallest and largest of the 40 trials, medians are given per round.

| | Before | After |
|---|---|---|
| A follower comes back after 1 s cut off: trials with a new leader, 3 nodes | 40 of 40 | 0 of 40 |
| The same, 5 nodes | 40 of 40 | 0 of 40 |
| Longest gap between writes while it comes back, 3 nodes | 281 and 275 ms (140 to 486) | 2.5 and 5.4 ms (1.7 to 20) |
| The same, 5 nodes | 214 and 208 ms (132 to 498) | 3.4 and 5.4 ms (2.4 to 19) |
| The leader can send but not receive: time until a write, 3 nodes | none within 3 s, 40 of 40 | 285 and 279 ms (202 to 337) |
| The same, 5 nodes | none within 3 s, 40 of 40 | 234 and 233 ms (181 to 297) |
| The leader is stopped: time until a write, 3 nodes | 124 and 116 ms (84 to 180) | 122 and 123 ms (84 to 201) |
| The same, 5 nodes | 111 and 110 ms (79 to 145) | 113 and 110 ms (85 to 126) |

`quorum serve` uses a 100 ms tick, so expect about ten times these times there.

### What it costs

**A leader steps down sooner on a very bad network.** It used to stay leader without a
majority, which was of no use but looked stable. With messages lost at random,
simulated, 3 and 5 nodes, 100,000 ticks each (`TestMeasureElectionsUnderLoss`, the same
numbers on every machine):

| Messages lost | 3 nodes: no leader, before → after | New terms per 1,000 ticks | 5 nodes: no leader, before → after | New terms per 1,000 ticks |
|---|---|---|---|---|
| 5% | 0.03% → 0.00% | 0.17 → 0.00 | 0.02% → 0.00% | 0.15 → 0.00 |
| 10% | 0.04% → 0.01% | 0.38 → 0.01 | 0.12% → 0.00% | 0.82 → 0.00 |
| 20% | 0.74% → 0.21% | 2.79 → 0.13 | 1.67% → 0.01% | 5.17 → 0.01 |
| 30% | 3.02% → 2.41% | 7.90 → 1.53 | 8.78% → 1.44% | 16.75 → 0.92 |
| 40% | 10.27% → 14.20% | 18.48 → 7.91 | 28.61% → 15.27% | 37.10 → 8.37 |
| 50% | 25.70% → 42.22% | 35.05 → 19.19 | 57.20% → 59.98% | 59.07 → 24.44 |

"Before" counts a leader without a majority as a leader, which flatters it. A cluster of
two voters is the most exposed, since it needs every node: one bad election timeout is
enough.

**Reads** still ask a majority each time and do not rely on either rule. What changes is
a read on a leader that is cut off: it used to wait until the link came back, and is now
refused after one to two election timeouts, so the client can ask elsewhere. A write
there still waits, because its entry may yet commit.

**An election takes one more round trip**, between the pre-vote and the vote. Over
loopback that does not show in the times above. Between distant machines it will.

**A mixed cluster.** Nodes from before this change do not ignore a pre-vote. They move to
its higher term first, and then do not answer it. While they are the majority, an upgraded
node cannot be elected, and even one old node can block a three node cluster while the
third node is down. So writes may stop during a rolling upgrade.

## 11. Every write fills whole blocks of the log, although that costs disk space

A new entry used to go right behind the last one. A drive that destroys the sector it is writing
when the power goes could take the last, acknowledged entry with it ([BUGS.md](BUGS.md) §39). Now
each write ends with a padding record up to a multiple of 4,096 bytes, so no write touches a
block that holds something synced.

**What it costs**, measured on 27 December 2026 on one laptop (WSL2, ext4), before and after in turns.
The laptop was busy with other work (load about 11), so small differences mean nothing.

| | Before | After |
|---|---:|---:|
| Log growth for one entry of 100 bytes | 130 B | 4,096 B |
| Log after 20,000 writes of 256 bytes, one client | 5.9 MB | 81.9 MB |
| Log after 50,500 writes of 256 bytes, 64 clients | 14.9 MB | 18.4 MB |
| The first start after the 20,000 writes, reading the log | 42 and 29 ms | 166 and 98 ms |
| One write with its fsync (`BenchmarkAppend`, median of 8 runs) | 1.43 ms | 1.63 ms |
| Written to the device for that, metadata included (typical run) | 16 KB | 24 to 28 KB |
| 3 nodes, 1 client (median of 11 runs) | 248 writes/s | 212 writes/s |
| 3 nodes, 4 clients | 452 writes/s | 402 writes/s |
| 3 nodes, 16 clients | 1,661 writes/s | 1,374 writes/s |
| 3 nodes, 64 clients | 5,087 writes/s | 4,898 writes/s |

The ranges of the runs overlap for every number of clients. Without padding, the system already wrote the whole
last block again for each small entry. The extra time is probably for giving the file a new block
each time.

**Why it is not an option that is off.** Keeping what was acknowledged is what this store is for, and
a user cannot easily find out what a drive does when the power goes. The space is only needed for a
while: a start and a compaction copy the log without the old padding, and waiting writes share
one block. With compaction off and few clients the log still grows many times as fast as
before, 32 times for entries of 100 bytes, so set `-snapshot-threshold` there.

**What lost:**

- *Padding to 512 bytes* saves space, but file systems commonly write 4,096 byte blocks, so the old
  sectors would be written again anyway.
- *Leaving the gap empty instead of filling it with a record.* A gap reads as zeros, and so does
  a write that never arrived. A record with a checksum tells the two apart.
- *Writing the last block to two places in turns.* That needs almost no extra space. It also needs
  a new file format and a choice between two copies at every start, which is much more to get wrong.
