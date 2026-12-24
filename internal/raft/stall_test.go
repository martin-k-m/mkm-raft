package raft

import "testing"

// These pin docs/BUGS.md §20. No test here ever ticks, so nothing is hidden by a
// heartbeat coming to the rescue: a write has to commit on messages alone.

func (net *network) deliver(msgs ...Message) {
	for _, m := range msgs {
		net.nodes[m.To].Step(m)
	}
}

func (net *network) proposeOnly(id uint64, data string) {
	net.nodes[id].Step(Message{Type: MsgProp, Entries: []Entry{{Data: []byte(data)}}})
}

func compactAll(t *testing.T, n *Node) {
	t.Helper()
	if err := n.Compact(n.Committed(), nil); err != nil {
		t.Fatal(err)
	}
}

func to(id uint64, msgs []Message) (out []Message) {
	for _, m := range msgs {
		if m.To == id {
			out = append(out, m)
		}
	}
	return out
}

func TestAnOvertakenAcknowledgementDoesNotStallTheNextWrite(t *testing.T) {
	net := newNetwork(t, 1, 2, 3)
	net.campaign(1)
	net.isolate(3) // so the leader needs node 2 for every commit
	leader, follower := net.nodes[1], net.nodes[2]

	net.proposeOnly(1, "a")
	first := to(2, leader.ReadMessages())
	net.proposeOnly(1, "b")
	second := to(2, leader.ReadMessages())
	net.deliver(first...)
	early := follower.ReadMessages()
	net.deliver(second...)
	late := follower.ReadMessages()

	net.deliver(late...) // the newer acknowledgement gets there first
	net.pump()
	if leader.Committed() != leader.LastIndex() {
		t.Fatalf("committed %d of %d", leader.Committed(), leader.LastIndex())
	}
	compactAll(t, leader)
	net.deliver(early...)
	if got := leader.Progress(2); got != follower.LastIndex() {
		t.Fatalf("an older acknowledgement took node 2 from %d back to %d", follower.LastIndex(), got)
	}

	net.propose(1, "c")
	if leader.Committed() != leader.LastIndex() {
		t.Fatalf("committed %d of %d: the write waits for a heartbeat", leader.Committed(), leader.LastIndex())
	}
}

func TestWritesDuringASnapshotAreSentWhenItArrives(t *testing.T) {
	net := newNetwork(t, 1, 2, 3)
	net.campaign(1)
	leader := net.nodes[1]
	net.isolate(2)
	net.propose(1, "a")
	compactAll(t, leader)
	net.heal()
	net.isolate(3) // now only node 2 can complete a majority, and it is behind

	for i := 0; i < 5; i++ {
		net.proposeOnly(1, "b")
	}
	queued := to(2, leader.ReadMessages())
	snaps := 0
	for _, m := range queued {
		if m.Type == MsgSnap {
			snaps++
		}
	}
	if snaps != 1 {
		t.Fatalf("%d snapshots sent for one gap, want 1", snaps)
	}
	net.deliver(queued...)
	net.pump()
	if leader.Committed() != leader.LastIndex() {
		t.Fatalf("committed %d of %d: the writes wait for a heartbeat", leader.Committed(), leader.LastIndex())
	}
}

// A lost snapshot is sent again by the heartbeat.
func TestALostSnapshotIsSentAgain(t *testing.T) {
	net := newNetwork(t, 1, 2, 3)
	net.campaign(1)
	leader := net.nodes[1]
	net.isolate(2)
	net.propose(1, "a")
	compactAll(t, leader)
	net.propose(1, "b") // the snapshot for node 2 goes nowhere
	net.heal()
	leader.Tick()
	net.pump()
	if got := net.nodes[2].LastIndex(); got != leader.LastIndex() {
		t.Fatalf("node 2 ends at %d, the leader at %d", got, leader.LastIndex())
	}
}

// What a node acknowledged before it left the cluster says nothing about the
// empty disk it may come back with.
func TestANodeThatComesBackEmptyIsCaughtUp(t *testing.T) {
	net := newNetwork(t, 1, 2, 3)
	net.campaign(1)
	net.propose(1, "a")
	leader := net.nodes[1]
	change := func(voters ...uint64) {
		t.Helper()
		if _, err := leader.ProposeConfChange(voters); err != nil {
			t.Fatal(err)
		}
	}
	change(1, 2)
	net.pump()
	net.nodes[3] = New(Config{ID: 3, Peers: []uint64{1, 2}, ElectionTick: 10, HeartbeatTick: 1})
	change(1, 2, 3)
	if got := leader.Progress(3); got != 0 {
		t.Fatalf("the leader counts node 3 as holding the log up to %d before it has said anything", got)
	}
	net.pump()
	if got := net.nodes[3].LastIndex(); got != leader.LastIndex() {
		t.Fatalf("node 3 ends at %d, the leader at %d", got, leader.LastIndex())
	}
}
