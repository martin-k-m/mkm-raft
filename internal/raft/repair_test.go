package raft

import "testing"

// These pin the bugs in docs/BUGS.md that the crash simulator found. In each,
// node 2 holds entries 3 to 5 from a leader that died before committing them,
// so nothing it says may claim they match the new leader's log.

func staleTailNode() *Node {
	n := New(Config{ID: 2, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1})
	n.Restore(2, None, []Entry{{Term: 1, Index: 1}, {Term: 1, Index: 2}, {Term: 1, Index: 3}, {Term: 1, Index: 4}, {Term: 1, Index: 5}})
	return n
}

func onlyReply(t *testing.T, n *Node) Message {
	t.Helper()
	msgs := n.ReadMessages()
	if len(msgs) != 1 {
		t.Fatalf("got %d replies, want 1", len(msgs))
	}
	return msgs[0]
}

func TestSnapshotRepliesClaimOnlyWhatWasShownToMatch(t *testing.T) {
	n := staleTailNode()
	install := Message{Type: MsgSnap, From: 1, Term: 2, Snap: &Snapshot{Index: 3, Term: 1, Config: n.Config()}}

	n.Step(install)
	if got := onlyReply(t, n).Match; got != 3 {
		t.Fatalf("after installing a snapshot at 3 the reply claims a match at %d", got)
	}
	n.Step(install) // delivered again, or late
	if got := onlyReply(t, n).Match; got != 3 {
		t.Fatalf("a repeated snapshot at 3 was answered with a match at %d", got)
	}
}

func TestAnOldAppendBelowTheSnapshotCommitsNothingItDidNotProve(t *testing.T) {
	n := staleTailNode()
	n.Step(Message{Type: MsgSnap, From: 1, Term: 2, Snap: &Snapshot{Index: 3, Term: 1, Config: n.Config()}})
	n.ReadMessages()

	n.Step(Message{Type: MsgApp, From: 1, Term: 2, LogIndex: 1, LogTerm: 1, Entries: []Entry{{Term: 1, Index: 2}}, Commit: 5})
	if got := onlyReply(t, n).Match; got != 3 {
		t.Fatalf("the reply claims a match at %d, want the snapshot's 3", got)
	}
	if n.Committed() != 3 {
		t.Fatalf("committed %d: entries 4 and 5 were never confirmed by this leader", n.Committed())
	}
}

func TestRestoreDropsALogThatContradictsTheSnapshot(t *testing.T) {
	n := New(Config{ID: 2, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1})
	n.RestoreSnapshot(&Snapshot{Index: 3, Term: 2, Config: n.Config()})
	n.Restore(2, None, []Entry{{Term: 1, Index: 1}, {Term: 1, Index: 2}, {Term: 1, Index: 3}, {Term: 1, Index: 4}})
	if n.LastIndex() != 3 {
		t.Fatalf("last index %d: entry 4 follows a term 1 entry the snapshot says is term 2", n.LastIndex())
	}
}

// A node removed by an entry that has not committed may be the only one with
// the longest log, so it still has to be able to stand for election.
func TestARemovedNodeCampaignsUntilItsRemovalCommits(t *testing.T) {
	without1 := EncodeConfiguration(Configuration{Voters: []uint64{2, 3}})
	for _, committed := range []bool{false, true} {
		n := New(Config{ID: 1, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1})
		n.Restore(1, None, []Entry{{Term: 1, Index: 1, Type: EntryConfChange, Data: without1}})
		if committed {
			n.log.commitTo(1)
		}
		n.Step(Message{Type: MsgHup})
		if got := n.Role() == Candidate; got == committed {
			t.Fatalf("removal committed=%v, campaigned=%v", committed, got)
		}
	}
}
