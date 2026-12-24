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

// A leader elected after the final configuration entry was appended has never
// replicated to the nodes it removed, so it has no next index for them. Telling
// one of them about the commit must still send a message it can answer.
func TestANewLeaderTellsARemovedNodeFromARealIndex(t *testing.T) {
	joint := EncodeConfiguration(Configuration{Voters: []uint64{1, 2}, Outgoing: []uint64{1, 2, 3}})
	final := EncodeConfiguration(Configuration{Voters: []uint64{1, 2}})
	n := New(Config{ID: 1, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1})
	n.Restore(1, None, []Entry{{Term: 1, Index: 1, Type: EntryConfChange, Data: joint}, {Term: 1, Index: 2, Type: EntryConfChange, Data: final}})
	n.Step(Message{Type: MsgHup})
	n.Step(Message{Type: MsgVoteResp, From: 2, Term: n.Term()})
	if n.Role() != Leader {
		t.Fatalf("role %v, want leader", n.Role())
	}
	n.ReadMessages()
	n.Step(Message{Type: MsgAppResp, From: 2, Term: n.Term(), Match: n.LastIndex()})
	told := false
	for _, m := range n.ReadMessages() {
		if m.To != 3 {
			continue
		}
		told = true
		if m.LogIndex > n.LastIndex() {
			t.Fatalf("append to the removed node starts after index %d; the log ends at %d", m.LogIndex, n.LastIndex())
		}
	}
	if !told {
		t.Fatal("the removed node was not told the change committed")
	}
}

// A late rejection can reach a leader from a node that is no longer a member,
// and that this leader has never sent anything to. The answer must start from a
// real index: starting below zero is rejected again, and so on for the whole
// term.
func TestARejectionFromAStrangerIsNotAnsweredFromAnImpossibleIndex(t *testing.T) {
	n := New(Config{ID: 1, Peers: []uint64{1, 2}, ElectionTick: 10, HeartbeatTick: 1})
	n.Step(Message{Type: MsgHup})
	n.Step(Message{Type: MsgVoteResp, From: 2, Term: n.Term()})
	if n.Role() != Leader {
		t.Fatalf("role %v, want leader", n.Role())
	}
	n.ReadMessages()
	n.Step(Message{Type: MsgAppResp, From: 3, Term: n.Term(), Reject: true, Match: 0})
	for _, m := range n.ReadMessages() {
		if m.LogIndex > n.LastIndex() {
			t.Fatalf("append to node %d starts after index %d; the log ends at %d", m.To, m.LogIndex, n.LastIndex())
		}
	}
}

// Node 2 holds 100 entries from a leader that died before committing them. The
// new leader has to get past them in a few round trips and not in a hundred.
func TestALongConflictingTailIsRepairedQuickly(t *testing.T) {
	net := newNetwork(t, 1, 2, 3)
	tail := []Entry{{Term: 1, Index: 1}}
	for i := uint64(2); i <= 101; i++ {
		tail = append(tail, Entry{Term: 1, Index: i})
	}
	net.nodes[2].Restore(1, None, tail)
	var own []Entry
	for i := uint64(1); i <= 90; i++ {
		own = append(own, Entry{Term: 2, Index: i})
	}
	net.nodes[1].Restore(2, None, own)
	net.nodes[1].Step(Message{Type: MsgHup})

	for round := 0; round < 12; round++ { // the election takes two of these
		var batch []Message
		for id := uint64(1); id <= 3; id++ {
			batch = append(batch, net.nodes[id].ReadMessages()...)
		}
		net.deliver(batch...)
	}
	leader := net.nodes[1]
	if got := net.nodes[2]; got.LastIndex() != leader.LastIndex() || got.log.lastTerm() != leader.log.lastTerm() {
		t.Fatalf("node 2 still ends at %d (term %d), the leader at %d (term %d)", got.LastIndex(), got.log.lastTerm(), leader.LastIndex(), leader.log.lastTerm())
	}
}

// Node 2 differs only in its last few entries. All of its log is from one term,
// so going back a whole term would resend everything, here as a snapshot.
func TestAShortConflictingTailResendsOnlyTheTail(t *testing.T) {
	net := newNetwork(t, 1, 2, 3)
	entries := func(from, to, term uint64) (out []Entry) {
		for i := from; i <= to; i++ {
			out = append(out, Entry{Term: term, Index: i})
		}
		return out
	}
	leader := net.nodes[1]
	leader.RestoreSnapshot(&Snapshot{Index: 50, Term: 1, Config: leader.Config()})
	leader.Restore(2, None, append(entries(51, 95, 1), entries(96, 97, 2)...))
	net.nodes[2].Restore(1, None, entries(1, 100, 1))
	net.isolate(3)

	leader.Step(Message{Type: MsgHup})
	sent := 0
	for round := 0; round < 12; round++ {
		out := leader.ReadMessages()
		for _, m := range to(2, out) {
			if m.Type == MsgSnap {
				t.Fatal("a snapshot was sent to a node that needed three entries")
			}
			sent += len(m.Entries)
		}
		net.deliver(to(2, out)...)
		net.deliver(net.nodes[2].ReadMessages()...)
	}
	if got := net.nodes[2]; got.LastIndex() != 98 || got.log.lastTerm() != 3 {
		t.Fatalf("node 2 ends at %d (term %d), want 98 (term 3)", got.LastIndex(), got.log.lastTerm())
	}
	if sent > 6 {
		t.Fatalf("%d entries sent to replace a tail of three", sent)
	}
}

func TestALateRejectionDoesNotRewindAFollower(t *testing.T) {
	net := newNetwork(t, 1, 2, 3)
	net.campaign(1)
	net.propose(1, "a")
	leader := net.nodes[1]
	next := leader.next[2]
	leader.Step(Message{Type: MsgAppResp, From: 2, Term: leader.Term(), Reject: true, Match: 0})
	if leader.next[2] != next {
		t.Fatalf("a late rejection moved node 2 from %d back to %d", next, leader.next[2])
	}
	if n := len(leader.ReadMessages()); n != 0 {
		t.Fatalf("a late rejection was answered with %d messages", n)
	}
}
