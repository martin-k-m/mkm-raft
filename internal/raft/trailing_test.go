package raft

import (
	"errors"
	"testing"
)

// These are about Config.TrailingEntries: a log that still holds some of the
// entries its snapshot covers.

// leaderWith returns node 1 leading nodes 2 and 3 in term 1, with a committed log
// up to last. Node 2 has acknowledged all of it, node 3 nothing.
func leaderWith(t *testing.T, trailing, last uint64) *Node {
	t.Helper()
	n := New(Config{ID: 1, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1, TrailingEntries: trailing})
	n.Step(Message{Type: MsgHup})
	n.Step(Message{Type: MsgVoteResp, From: 2, Term: n.Term()})
	growTo(t, n, last)
	return n
}

func growTo(t *testing.T, n *Node, last uint64) {
	t.Helper()
	for n.LastIndex() < last {
		n.Step(Message{Type: MsgProp, Entries: []Entry{{Data: []byte{byte(n.LastIndex() + 1)}}}})
	}
	n.Step(Message{Type: MsgAppResp, From: 2, Term: n.Term(), Match: last})
	if n.Role() != Leader || n.Committed() != last {
		t.Fatalf("role %v, committed %d, want a leader at %d", n.Role(), n.Committed(), last)
	}
	n.ReadMessages()
}

func mustCompact(t *testing.T, n *Node, index uint64) {
	t.Helper()
	if err := n.Compact(index, []byte("state")); err != nil {
		t.Fatalf("Compact(%d): %v", index, err)
	}
}

// nextTo returns what the leader sends node 3 after it says its log ends at last.
func nextTo3(t *testing.T, n *Node, last uint64) Message {
	t.Helper()
	n.Step(Message{Type: MsgAppResp, From: 3, Term: n.Term(), Match: last})
	n.ReadMessages()
	n.Tick()
	for _, m := range to(3, n.ReadMessages()) {
		if m.Type == MsgSnap || len(m.Entries) > 0 {
			return m
		}
	}
	t.Fatal("node 3 was sent neither entries nor a snapshot")
	return Message{}
}

func TestCompactKeepsTrailingEntries(t *testing.T) {
	n := leaderWith(t, 3, 10)
	mustCompact(t, n, 8)
	if n.SnapshotIndex() != 8 || n.FirstIndex() != 6 || n.LastIndex() != 10 {
		t.Fatalf("snapshot at %d, log %d to %d, want 8 and 6 to 10", n.SnapshotIndex(), n.FirstIndex(), n.LastIndex())
	}
	// Entries 6 to 8 are still there, but a snapshot already covers them.
	if err := n.Compact(8, nil); !errors.Is(err, ErrCompacted) {
		t.Fatalf("a second snapshot at 8: %v, want ErrCompacted", err)
	}
	if err := n.Compact(7, nil); !errors.Is(err, ErrCompacted) {
		t.Fatalf("a snapshot older than the one held: %v, want ErrCompacted", err)
	}
}

func TestFewerEntriesThanTrailingDiscardsNothing(t *testing.T) {
	n := leaderWith(t, 100, 10)
	mustCompact(t, n, 8)
	if n.SnapshotIndex() != 8 || n.FirstIndex() != 1 {
		t.Fatalf("snapshot at %d, log from %d, want 8 and 1", n.SnapshotIndex(), n.FirstIndex())
	}
	if m := nextTo3(t, n, 1); m.Type != MsgApp || m.LogIndex != 1 {
		t.Fatalf("sent %v after %d, want entries after 1", m.Type, m.LogIndex)
	}
}

// The boundary: entry 5 is the last one discarded, and its term is still known, so
// a follower that ends there can be sent entries. One that ends at 4 cannot.
func TestSnapshotIsSentOnlyBelowTheTrailingEntries(t *testing.T) {
	n := leaderWith(t, 3, 10)
	mustCompact(t, n, 8)
	m := nextTo3(t, n, 5)
	if m.Type != MsgApp || m.LogIndex != 5 || m.LogTerm != 1 || len(m.Entries) != 5 || m.Entries[0].Index != 6 {
		t.Fatalf("to a follower ending at 5: %+v, want entries 6 to 10 after index 5, term 1", m)
	}

	n = leaderWith(t, 3, 10)
	mustCompact(t, n, 8)
	if m := nextTo3(t, n, 4); m.Type != MsgSnap || m.Snap.Index != 8 {
		t.Fatalf("to a follower ending at 4: %+v, want the snapshot at 8", m)
	}
}

// Sending a snapshot takes time, and the leader may take its next one meanwhile.
// With as many trailing entries as there are between two snapshots, the follower
// goes on from the log. Without, it would be sent the next snapshot, and so on.
func TestASnapshotThatTookLongIsFollowedByEntries(t *testing.T) {
	const every = 5
	n := leaderWith(t, every, 10)
	mustCompact(t, n, 10)
	if m := nextTo3(t, n, 1); m.Type != MsgSnap || m.Snap.Index != 10 {
		t.Fatalf("got %+v, want the snapshot at 10", m)
	}
	growTo(t, n, 10+every)
	mustCompact(t, n, 10+every)
	if m := nextTo3(t, n, 10); m.Type != MsgApp || m.LogIndex != 10 || len(m.Entries) != every {
		t.Fatalf("after installing it, got %v after %d with %d entries, want entries 11 to 15", m.Type, m.LogIndex, len(m.Entries))
	}
}

func TestTrailingEntriesDoNotPileUp(t *testing.T) {
	n := leaderWith(t, 4, 5)
	for last := uint64(5); last <= 200; last += 5 {
		growTo(t, n, last)
		mustCompact(t, n, last)
		if got := len(n.Entries()) - 1; got > 4 {
			t.Fatalf("%d entries left after the snapshot at %d, want at most 4", got, last)
		}
	}
}

// --- restart -------------------------------------------------------------------

func restarted(trailing uint64, snap *Snapshot, entries ...Entry) *Node {
	n := New(Config{ID: 1, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1, TrailingEntries: trailing})
	n.RestoreSnapshot(snap)
	n.Restore(3, None, entries)
	return n
}

func TestRestoreAroundASnapshot(t *testing.T) {
	voters := Configuration{Voters: []uint64{1, 2, 3}}
	at5 := &Snapshot{Index: 5, Term: 2, Config: voters}
	for _, c := range []struct {
		name                  string
		trailing              uint64
		entries               []Entry
		first, last           uint64
		sentinelTerm, lastone uint64
	}{
		// Entry 3 becomes the sentinel: nothing on disk says what term entry 2 had.
		{"the log starts below the snapshot", 9, []Entry{ent(1, 3), ent(2, 4), ent(2, 5), ent(2, 6)}, 4, 6, 1, 2},
		// Power was lost between saving the snapshot and shortening the log.
		{"the log is longer than wanted", 2, []Entry{ent(1, 1), ent(1, 2), ent(1, 3), ent(2, 4), ent(2, 5), ent(2, 6)}, 4, 6, 1, 2},
		{"no trailing entries wanted", 0, []Entry{ent(1, 3), ent(2, 4), ent(2, 5), ent(2, 6)}, 6, 6, 2, 2},
		{"the log starts after the snapshot", 9, []Entry{ent(2, 6), ent(3, 7)}, 6, 7, 2, 3},
		// Power was lost while a leader's snapshot was being installed. The entries
		// below it may be from a leader that never committed them.
		{"the log disagrees with the snapshot", 9, []Entry{ent(1, 3), ent(1, 4), ent(1, 5), ent(1, 6)}, 6, 5, 2, 2},
		{"the log ends before the snapshot", 9, []Entry{ent(1, 2), ent(1, 3), ent(1, 4)}, 6, 5, 2, 2},
		{"the log is empty", 9, nil, 6, 5, 2, 2},
	} {
		n := restarted(c.trailing, at5, c.entries...)
		if n.FirstIndex() != c.first || n.LastIndex() != c.last {
			t.Errorf("%s: log from %d to %d, want %d to %d", c.name, n.FirstIndex(), n.LastIndex(), c.first, c.last)
			continue
		}
		if got := n.log.term(c.first - 1); got != c.sentinelTerm {
			t.Errorf("%s: term %d just before the log, want %d", c.name, got, c.sentinelTerm)
		}
		if got := n.log.lastTerm(); got != c.lastone {
			t.Errorf("%s: last term %d, want %d", c.name, got, c.lastone)
		}
		// Trailing entries are applied already: the snapshot holds what they did.
		if n.SnapshotIndex() != 5 || n.Committed() != 5 || len(n.CommittedEntries(5)) != 0 {
			t.Errorf("%s: snapshot %d, committed %d, want 5 and 5", c.name, n.SnapshotIndex(), n.Committed())
		}
		for i, e := range n.Entries() {
			if e.Index != n.Entries()[0].Index+uint64(i) {
				t.Errorf("%s: index %d in slot %d", c.name, e.Index, i)
			}
		}
	}
}

// A new leader overwrites what was not committed, next to trailing entries that were.
func TestAConflictAfterARestartLeavesTheTrailingEntries(t *testing.T) {
	n := restarted(9, &Snapshot{Index: 5, Term: 2, Config: Configuration{Voters: []uint64{1, 2, 3}}},
		ent(2, 3), ent(2, 4), ent(2, 5), ent(2, 6), ent(2, 7))
	n.Step(Message{Type: MsgApp, From: 2, Term: 4, LogIndex: 4, LogTerm: 2, Entries: []Entry{ent(2, 5), ent(4, 6)}, Commit: 6})
	if n.FirstIndex() != 4 || n.LastIndex() != 6 || n.log.term(5) != 2 || n.log.term(6) != 4 || n.Committed() != 6 {
		t.Fatalf("log %d to %d, terms %d and %d at 5 and 6, committed %d",
			n.FirstIndex(), n.LastIndex(), n.log.term(5), n.log.term(6), n.Committed())
	}
}

// --- membership ------------------------------------------------------------------

// The trailing entries can hold membership entries, older than the snapshot or the
// one it got its configuration from. Before and after a restart, and once they are
// discarded, the node has to be in the same configuration.
func TestMembershipWithTrailingConfigurationEntries(t *testing.T) {
	n := New(Config{ID: 1, Peers: []uint64{1}, ElectionTick: 10, HeartbeatTick: 1, TrailingEntries: 3})
	n.Step(Message{Type: MsgHup}) // entry 1; a single voter commits alone
	for _, id := range []uint64{7, 8} {
		if _, err := n.AddLearner(id); err != nil { // entries 2 and 3
			t.Fatal(err)
		}
	}
	write := func(last uint64) {
		for n.LastIndex() < last {
			n.Step(Message{Type: MsgProp, Entries: []Entry{{Data: []byte("x")}}})
		}
	}
	want := Configuration{Voters: []uint64{1}, Learners: []uint64{7, 8}}
	for _, at := range []uint64{4, 5, 6, 9} { // both entries held, both, one, none
		write(at)
		mustCompact(t, n, at)
		n.recomputeConfig()
		if !n.Config().Equal(want) || !n.Snapshot().Config.Equal(want) {
			t.Fatalf("at %d: configuration %v, in the snapshot %v, want %v", at, n.Config(), n.Snapshot().Config, want)
		}
		again := restarted(3, n.Snapshot(), n.Entries()[1:]...)
		if !again.Config().Equal(want) || again.ConfChangeInFlight() {
			t.Fatalf("restarted at %d: configuration %v, in flight %v, want %v", at, again.Config(), again.ConfChangeInFlight(), want)
		}
	}
}
