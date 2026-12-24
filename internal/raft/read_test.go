package raft

import "testing"

func TestReadIsConfirmedByAMajorityWithoutALogEntry(t *testing.T) {
	net := newNetwork(t, 1, 2, 3)
	net.campaign(1)
	leader := net.nodes[1]
	last := leader.LastIndex()

	round, index, ok := leader.RequestRead()
	if !ok || index != leader.Committed() {
		t.Fatalf("ok=%v index=%d, want the commit index %d", ok, index, leader.Committed())
	}
	if leader.ReadConfirmed() >= round {
		t.Fatal("confirmed before any node answered")
	}
	net.pump()
	if leader.ReadConfirmed() < round {
		t.Fatal("not confirmed by a healthy cluster")
	}
	if leader.LastIndex() != last {
		t.Fatal("a read wrote to the log")
	}
	if _, _, ok := net.nodes[2].RequestRead(); ok {
		t.Fatal("a follower accepted a read")
	}
}

// Reads that arrive while a round is out share the next one. They must not use
// the one that is out: its answers may have been given before they arrived.
func TestReadsThatArriveDuringARoundShareTheNextOne(t *testing.T) {
	net := newNetwork(t, 1, 2, 3)
	net.campaign(1)
	leader := net.nodes[1]

	first, _, _ := leader.RequestRead()
	asked := leader.ReadMessages()
	second, _, _ := leader.RequestRead()
	third, _, _ := leader.RequestRead()
	if second != first+1 || third != second {
		t.Fatalf("rounds %d, %d, %d", first, second, third)
	}
	if n := len(leader.ReadMessages()); n != 0 {
		t.Fatalf("%d messages sent for reads that have to wait", n)
	}
	net.deliver(asked...)
	old := net.nodes[2].ReadMessages()
	net.deliver(old...)
	if leader.ReadConfirmed() != first {
		t.Fatalf("confirmed round %d, want %d", leader.ReadConfirmed(), first)
	}
	// The second round is on its way now. Late and repeated answers to the first
	// one do not count for it.
	net.deliver(old...)
	net.deliver(net.nodes[3].ReadMessages()...)
	if leader.ReadConfirmed() != first {
		t.Fatal("an answer to an earlier round confirmed a later one")
	}
	net.pump()
	if leader.ReadConfirmed() != second {
		t.Fatalf("confirmed round %d, want %d", leader.ReadConfirmed(), second)
	}
}

func TestALeaderThatWasReplacedConfirmsNoRead(t *testing.T) {
	net := newNetwork(t, 1, 2, 3)
	net.campaign(1)
	old := net.nodes[1]
	net.isolate(1)
	net.campaign(2)
	net.propose(2, "newer")

	round, _, ok := old.RequestRead()
	if !ok {
		t.Fatal("the old leader should still believe that it leads")
	}
	for i := 0; i < 30; i++ { // it keeps asking
		old.Tick()
		net.pump()
	}
	if old.ReadConfirmed() >= round {
		t.Fatal("a replaced leader confirmed a read with nobody behind it")
	}
	net.heal()
	old.Tick()
	net.pump()
	if old.Role() == Leader || old.ReadConfirmed() >= round {
		t.Fatalf("after healing: role %v, confirmed %d", old.Role(), old.ReadConfirmed())
	}
}

// A new leader holds every committed entry but may not know that they are
// committed. A read has to wait for its own first entry, which tells it.
func TestANewLeaderReadsNothingOlderThanItsOwnFirstEntry(t *testing.T) {
	net := newNetwork(t, 1, 2, 3)
	net.campaign(1)
	net.proposeOnly(1, "a")
	net.deliver(net.nodes[1].ReadMessages()...)
	net.deliver(net.nodes[2].ReadMessages()...) // committed, and only node 1 knows
	written := net.nodes[1].Committed()
	net.nodes[1].ReadMessages()
	net.nodes[3].ReadMessages()
	net.isolate(1)

	next := net.nodes[2]
	next.Step(Message{Type: MsgHup})
	net.deliver(to(3, next.ReadMessages())...)
	net.deliver(to(2, net.nodes[3].ReadMessages())...)
	if next.Role() != Leader || next.Committed() >= written {
		t.Fatalf("setup: role %v, committed %d of %d", next.Role(), next.Committed(), written)
	}
	if _, index, _ := next.RequestRead(); index <= written {
		t.Fatalf("a read at index %d can miss the write at %d", index, written)
	}
}

func TestASingleVoterConfirmsItsOwnReads(t *testing.T) {
	net := newNetwork(t, 1)
	net.campaign(1)
	for i := 0; i < 3; i++ {
		if round, _, _ := net.nodes[1].RequestRead(); net.nodes[1].ReadConfirmed() != round {
			t.Fatal("not confirmed")
		}
	}
}

// During a membership change a read needs a majority of the old voters and a
// majority of the new ones. A learner counts for neither and is not asked.
func TestReadQuorumDuringAMembershipChange(t *testing.T) {
	net := newNetwork(t, 1, 2, 3)
	net.campaign(1)
	leader := net.nodes[1]
	leader.config = Configuration{Voters: []uint64{1, 4, 5}, Outgoing: []uint64{1, 2, 3}, Learners: []uint64{6}}

	for _, order := range [][]uint64{{6, 4, 5, 2}, {6, 2, 3, 4}} { // the last one completes it
		round, _, _ := leader.RequestRead()
		asked := leader.ReadMessages()
		if len(asked) != 4 || len(to(6, asked)) != 0 {
			t.Fatalf("asked %v, want nodes 2 to 5", asked)
		}
		for i, id := range order {
			if leader.ReadConfirmed() >= round {
				t.Fatalf("confirmed by nodes %v", order[:i])
			}
			leader.Step(Message{Type: MsgReadResp, From: id, Term: leader.Term(), Read: round})
		}
		if leader.ReadConfirmed() != round {
			t.Fatalf("not confirmed by nodes %v", order)
		}
	}
}
