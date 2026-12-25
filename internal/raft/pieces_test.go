package raft

import (
	"testing"
)

// These pin docs/BUGS.md §26: a follower that is far behind gets the log in
// pieces, one at a time, and heartbeats in between.

func behindBy(t *testing.T, writes int) (net *network, leader *Node) {
	t.Helper()
	net = newNetwork(t, 1, 2, 3)
	net.campaign(1)
	net.isolate(3)
	leader = net.nodes[1]
	leader.maxMessage = 25
	for range writes {
		net.propose(1, "0123456789") // two fit in a message
	}
	leader.ReadMessages()
	return net, leader
}

func TestALongLogGoesInPiecesOneAtATime(t *testing.T) {
	net, leader := behindBy(t, 20)
	follower := net.nodes[3]
	for range leader.heartbeatTimeout {
		leader.Tick()
	}
	pieces := 0
	for range 100 {
		sent := to(3, leader.ReadMessages())
		withEntries := 0
		for _, m := range sent {
			size := 0
			for _, e := range m.Entries {
				size += len(e.Data)
			}
			if size > leader.maxMessage {
				t.Fatalf("%d bytes in one message, the limit is %d", size, leader.maxMessage)
			}
			if size > 0 {
				withEntries++
			}
		}
		if withEntries > 1 {
			t.Fatalf("%d messages with entries on their way at once", withEntries)
		}
		pieces += withEntries
		// A write in between must not send the same entries again. The last piece is
		// an ordinary small message, and those are not held back.
		more := leader.held[3] != 0
		leader.sendAppend(3)
		if again := to(3, leader.ReadMessages()); more && len(again) > 0 {
			t.Fatalf("sent more before the last piece was acknowledged: %+v", again)
		}
		if len(sent) == 0 {
			break
		}
		net.deliver(sent...)
		net.deliver(to(1, follower.ReadMessages())...)
	}
	if follower.LastIndex() != leader.LastIndex() {
		t.Fatalf("the follower stopped at %d of %d, with no tick to help", follower.LastIndex(), leader.LastIndex())
	}
	if pieces < 10 {
		t.Fatalf("20 writes went in %d pieces", pieces)
	}
}

func TestALostPieceIsSentAgain(t *testing.T) {
	net, leader := behindBy(t, 20)
	for round := range 400 {
		if net.nodes[3].LastIndex() == leader.LastIndex() {
			return
		}
		leader.Tick()
		msgs := to(3, leader.ReadMessages())
		if round%3 != 0 { // lose the rest
			net.deliver(msgs...)
		}
		net.deliver(to(1, net.nodes[3].ReadMessages())...)
	}
	t.Fatalf("stuck at %d of %d", net.nodes[3].LastIndex(), leader.LastIndex())
}

// A new leader does not know yet how much a follower holds. The answer to a
// heartbeat does not say either, and must not send the leader back to the start.
func TestAHeartbeatAnswerDoesNotRewindAFollower(t *testing.T) {
	net := newNetwork(t, 1, 2, 3)
	net.campaign(1)
	for range 10 {
		net.propose(1, "x")
	}
	leader := net.nodes[1]
	leader.match[3] = 0 // as after an election
	before := leader.next[3]
	leader.Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: leader.Term(), Match: 0})
	if leader.next[3] < before {
		t.Fatalf("next went from %d back to %d", before, leader.next[3])
	}
}

// Until its removal commits a node may campaign, and it wins if its log is the
// longest. So it has to keep hearing from the leader until then. Otherwise two
// such nodes with different logs can take turns leading, each undoing what the
// other had sent of its log.
func TestANodeBeingRemovedKeepsHearingFromTheLeader(t *testing.T) {
	net := newNetwork(t, 1, 2, 3)
	net.campaign(1)
	leader, leaving := net.nodes[1], net.nodes[3]
	if _, err := leader.ProposeConfChange([]uint64{1, 2}); err != nil {
		t.Fatal(err)
	}
	for leader.Config().IsJoint() { // node 3 agrees to its removal, node 2 is slow
		sent := leader.ReadMessages()
		if len(sent) == 0 {
			t.Fatal("the joint entry never committed")
		}
		net.deliver(sent...)
		net.deliver(append(net.nodes[2].ReadMessages(), leaving.ReadMessages()...)...)
	}
	// Node 2 answers heartbeats and does not get the final entry, so that cannot
	// commit and the leader still has its majority.
	for range 10 * leaving.baseElection {
		leader.Tick()
		leaving.Tick()
		net.deliver(to(3, leader.ReadMessages())...)
		net.deliver(to(1, leaving.ReadMessages())...)
		net.deliver(Message{Type: MsgAppResp, From: 2, To: 1, Term: leader.Term()})
		if leaving.Role() != Follower {
			t.Fatal("the node being removed heard nothing and started an election")
		}
	}
	if leader.ConfChangeInFlight() == false {
		t.Fatal("the change committed, so this shows nothing")
	}
}

// newLeader returns node 1, just elected in term 3, with entries 1 to 10 of term 1,
// 11 to 20 of term 2, and its own at 21. Node 2 lacks what comes after 10.
func newLeader(t *testing.T) *Node {
	t.Helper()
	n := New(Config{ID: 1, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 2})
	var log []Entry
	for i := uint64(1); i <= 20; i++ {
		log = append(log, Entry{Term: 1 + (i-1)/10, Index: i, Data: []byte("0123456789")})
	}
	n.Restore(2, None, log)
	n.maxMessage = 25 // two entries
	n.Step(Message{Type: MsgHup})
	n.Step(Message{Type: MsgVoteResp, From: 3, To: 1, Term: 3})
	if n.Role() != Leader {
		t.Fatal("not elected")
	}
	return n
}

// Node 2 has said that it holds entries 1 to 10, and then restarts. It knows only
// what its snapshot covers to be committed, 5, and the rest of its log is from an
// old leader. So where it asks the leader to continue is below what it confirmed.
// The leader used to take that for an old message, every time.
func TestAFollowerThatRestartsWithAConflictingTailCatchesUp(t *testing.T) {
	leader := newLeader(t)
	leader.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 3, Match: 10})

	restarted := New(Config{ID: 2, Peers: []uint64{1, 2, 3}, ElectionTick: 1000, HeartbeatTick: 2})
	restarted.RestoreSnapshot(&Snapshot{Index: 5, Term: 1, Config: restarted.Config()})
	var log []Entry
	for i := uint64(6); i <= 20; i++ {
		log = append(log, Entry{Term: 1, Index: i, Data: []byte("0123456789")})
	}
	restarted.Restore(3, None, log)

	for range 300 {
		leader.Tick()
		for _, m := range to(2, leader.ReadMessages()) {
			restarted.Step(m)
		}
		for _, m := range restarted.ReadMessages() {
			leader.Step(m)
		}
	}
	if restarted.log.term(21) != 3 || restarted.Committed() != 21 {
		t.Fatalf("it holds %d entries, %d of them committed, and the leader has 21", restarted.LastIndex(), restarted.Committed())
	}
}

// Every write during a round trip repeats the question that the follower is about
// to refuse. That is one refusal, however often it arrives.
func TestARepeatedRejectionSendsOnePiece(t *testing.T) {
	leader := newLeader(t)
	follower := New(Config{ID: 2, Peers: []uint64{1, 2, 3}, ElectionTick: 1000, HeartbeatTick: 2})
	for range 20 {
		leader.Step(Message{Type: MsgProp, Entries: []Entry{{Data: []byte("w")}}})
	}
	for _, m := range to(2, leader.ReadMessages()) {
		follower.Step(m)
	}
	refusals := follower.ReadMessages()
	if len(refusals) < 10 {
		t.Fatalf("only %d refusals, so this shows nothing", len(refusals))
	}
	for _, m := range refusals {
		leader.Step(m)
	}
	if sent := to(2, leader.ReadMessages()); len(sent) != 1 {
		t.Fatalf("%d refusals of the same question were answered with %d messages", len(refusals), len(sent))
	}
}

// A heartbeat sends a piece again, with what was written since. If the first copy
// is still on its way the transport drops the second. The answer to the first then
// covers less than the leader last sent, and has to bring the next piece anyway.
func TestAnAnswerToTheFirstCopyOfAPieceBringsTheNext(t *testing.T) {
	net := newNetwork(t, 1, 2, 3)
	net.campaign(1)
	leader, follower := net.nodes[1], net.nodes[2]
	big := func() {
		leader.Step(Message{Type: MsgProp, Entries: []Entry{{Data: make([]byte, bulkBytes+1)}}})
	}
	big()
	first := to(2, leader.ReadMessages())
	big()
	for range leader.heartbeatTimeout {
		leader.Tick()
	}
	leader.ReadMessages() // dropped
	net.deliver(first...)
	net.deliver(to(1, follower.ReadMessages())...)
	for _, m := range to(2, leader.ReadMessages()) {
		if len(m.Entries) > 0 {
			return
		}
	}
	t.Fatal("nothing goes out before the next heartbeat")
}

// Small writes still in flight are answered while a large piece is on its way.
// Those answers are progress, but they say nothing about the piece.
func TestAnswersToEarlierWritesDoNotResendALargePiece(t *testing.T) {
	net := newNetwork(t, 1, 2, 3)
	net.campaign(1)
	leader, follower := net.nodes[1], net.nodes[2]
	write := func(size int) {
		leader.Step(Message{Type: MsgProp, Entries: []Entry{{Data: make([]byte, size)}}})
	}
	large := 0
	sent := func() []Message {
		ms := to(2, leader.ReadMessages())
		for _, m := range ms {
			if m.Bulk() {
				large++
			}
		}
		return ms
	}
	for range 20 {
		write(1)
	}
	small := sent()
	write(1000 << 10)
	sent()
	for _, m := range small {
		follower.Step(m)
		for _, a := range to(1, follower.ReadMessages()) {
			leader.Step(a)
		}
		sent()
	}
	if large != 1 {
		t.Fatalf("the large piece was sent %d times", large)
	}
}
