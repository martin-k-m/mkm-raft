# Keeping log entries below a snapshot

Built with Claude Code.

## The problem

With compaction on, a node saves a snapshot every N entries. It used to delete every log
entry the snapshot covers. A follower that was one entry behind at that moment needed a
deleted entry, so the leader sent it the whole state. This could happen at every snapshot.
In a test, a follower that was never more than two entries behind was sent 20 snapshots in
20 rounds.

## The change

Each node keeps the last N entries below its snapshot (`-snapshot-trailing`). The leader sends a
snapshot only to a follower that needs something older. etcd does the same and calls them
catch-up entries.

The start of the log and the index of the snapshot used to be one number. Now they are two.
The log still remembers the term of the last entry it deleted, so the normal check on the
entry before a message works at the edge too.

## Why it is safe

- Only committed entries are below a snapshot, and committed entries never change.
- The snapshot is on disk before the log is shortened, as before.
- After a restart, old entries are used only if the log also holds the snapshot's last entry
  with the same term. Then everything before it is the same history. If not, a power cut
  interrupted the install of a leader's snapshot, and the old log is thrown away.
- A restart does not apply these entries again. The snapshot already includes them.

## The trade-off

The default is N, the same as the distance between two snapshots. Then a follower can install
a snapshot while the leader takes the next one, and still go on from the log. With fewer, it
could need another snapshot at once. The cost is up to N more entries in memory and on disk,
and they are written again at each snapshot. `-1` keeps none, as before.

## How it was tested

- Two tests fail on the old code and pass now: a follower two entries behind, and the same
  after all nodes lost power. Both count the snapshots sent.
- Tests for the edge of the log, conflicts, membership entries and four kinds of log that a
  restart can find.
- The crash simulator now runs with four settings, one of them "keep none". It also checks
  that every applied entry a node still holds is the right one.

## Limits

- The limit counts entries, not bytes. Large values make it expensive.
- The first restart after a snapshot can lose one of the kept entries, because the disk does
  not say which term came before the oldest one.
- A follower that has just installed a snapshot has no older entries to offer until it takes
  its own.
- The server copies its log in memory at every event, so a longer log costs some CPU time.
  This was not measured. Neither was the network traffic saved on a real cluster.
