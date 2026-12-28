# How snapshots are tested against power cuts

This page explains, in plain words, log compaction in mkm-raft and the
simulator that checks it. Claude Code helped build the simulator and the fixes.

## The problem

A Raft node keeps every write in a log and replays the log when it restarts. The
log never stops growing. **Compaction** fixes that: the node writes down its
current key-value map (a **snapshot**), then deletes the log entries the map
already includes, except for the last few. A follower that needs deleted entries is sent the snapshot
instead (**InstallSnapshot**).

Both steps delete history. If either is wrong, a write that a client was told
had succeeded can disappear, and nothing crashes to tell you.

## Saving a snapshot safely

Ten disk operations, in this order (`internal/storage/snapshot.go`):

1. Create `node.log.snap.tmp`, write the snapshot, fsync it.
2. Rename it over `node.log.snap`, then fsync the directory.
3. Create `node.log.tmp`, write the entries it keeps, fsync it.
4. Rename it over `node.log`, then fsync the directory.

Power can fail between any two. A rename swaps a whole file or nothing, so each
file is either the old one or the new one. The one awkward state is a new
snapshot next to an old log. Startup handles it (`server.New`): if the log
disagrees with the snapshot at the snapshot's index, everything from there on is
thrown away, and the log is rewritten before the node runs.

## The simulator

`internal/server/sim_test.go` runs a whole cluster in one goroutine:

- **The real code.** The same `Server` methods the event loop calls, the same
  storage code and the same Raft core.
- **A fake clock and network.** Messages are lost, duplicated, delayed,
  reordered and replayed. Partitions come and go. Leadership is handed over.
  In a third of runs the membership changes and learners join.
- **A fake disk** (`sim_disk_test.go`). It loses power between any two
  operations. Bytes that were not fsynced may be gone, half written or zero, also with
  later bytes of the same write in place. A new or
  renamed file whose directory was not fsynced may not be there, and two such
  renames may persist in either order. In half of the schedules without disk errors, a
  power cut also destroys a whole sector that was being written, with what was there before.
- **Two kinds of crash.** A power cut loses unsynced writes. In other crashes
  only the process dies, so unsynced writes are still there when it restarts, and
  a later power cut can still take them.
- **A lost disk.** In `TestSimWipedDisks` one node also gets an empty disk and restarts
  under its old id. The others must ignore it.
- **One seed decides everything.** A failing seed fails the same way again.

Each seed also draws its own fault mix: how much loss, delay, traffic and so
on. A rare bug usually needs a lot of one fault and little of the others.

## What it checks

After every event:

- When a follower says "my log matches yours up to index N", it does.
- A node that restarts still holds every entry it knew was committed.
- The first entries a node appends after a start would still be there if it started again.
- Every node that applies log index *i* applies the same entry there.
- A node's map equals the map you get by applying entries 1 to its applied index.
- At most one leader per term. At most one vote per node per term.
- A node never restarts at a lower term than it has told others, or without a vote
  it has given in its current term.
- Its log has no gaps, and terms never go down along it.
- No request is left waiting on an index that was already applied.
- When a node answers a read, it has applied everything that any node had applied
  when the read was asked.

At the end of a run all faults heal, and then:

- The cluster must agree again (nothing is stuck).
- A request still waiting on a node that never restarted must be answered, with
  no new writes to help it. The exception is a removed node that was never told.
- Every key is read back from the current leader. A leader can still change at
  this point, so after an error or a slow answer the read
  is asked again, until one succeeds or 1,500 ticks pass. The value it returns
  goes into the history.
- The whole client history must be **linearizable**: explainable by one copy of
  the data handling one request at a time.

A write with no answer is "in doubt": it may or may not have happened, and the
checker accepts either.

## Why believe a clean result

`tools/planted_bugs.py` puts bugs back one at a time, in a copy of the
repository, and runs the simulator on each. A bug the simulator does not report
would mean a clean run says nothing about that kind of mistake. Some are
out of its reach and only a unit test catches them, listed as `UNIT_TEST_ONLY` in
that file: some need rare messages (`internal/raft/repair_test.go`), two sit in the real disk code that the
simulator replaces (`internal/storage/fs_test.go`), and some only cost time
(`internal/raft/stall_test.go`).

A clean result can also be the simulator's own fault. It once wrote extra entries
at the end of each run, which hid requests that were never answered
([BUGS.md](docs/BUGS.md) §15).

`sim_steps_test.go` is the other half. It does not rely on luck: it repeats one
scripted install ten times, cutting power at each of the ten operations above.

## The one idea behind the worst bugs

A follower tells the leader "my log matches yours up to index N". The leader
counts that toward a majority. Before this work, three paths answered with the
follower's *last* index. A follower can hold leftover entries from an old leader
after that point, so the leader counted copies that did not exist, and one path
let the follower commit them. The rule now: claim only what this message showed
to match, or what is already committed.

The end checks alone rarely see this. The false claim only loses data if the
leader fails in the few ticks before the follower is repaired. That is why the
simulator also checks each claim at the moment it is made.

## What is not covered

- The disk is a model. It follows what POSIX promises, not any one filesystem,
  and it does not model bit rot. Failing operations are in `TestSimDiskErrors`.
- The simulator replaces the network layer (`internal/transport`) and the event
  loop's `select`. The tests that use real sockets cover those.
- A snapshot travels in one message. Large state would need it in pieces.
- On Windows a directory cannot be fsynced. Renames are written through; the
  name of a newly created file is not known to be durable there.
- Many random runs are evidence, not a proof.
