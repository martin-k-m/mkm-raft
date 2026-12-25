package raft

import "testing"

// A node that was cut off while it was removed. The leader tells it once, and a
// message that is lost is not sent again. See docs/BUGS.md §29.

// removeUnheard removes a node that hears nothing of it, and heals the network.
func removeUnheard(t *testing.T, c *ticking) (leader, removed *Node) {
	t.Helper()
	leader, others := c.settle(t)
	removed = c.nodes[others[0]]
	c.lost = cutOff(removed.ID())
	for range 5 {
		c.write(leader)
		c.run(3)
	}
	if _, err := leader.ProposeConfChange([]uint64{leader.ID(), others[1]}); err != nil {
		t.Fatal(err)
	}
	c.run(100)
	if leader.ConfChangeInFlight() || !removed.Config().IsVoter(removed.ID()) {
		t.Fatal("setup: want a removal that committed and that the node knows nothing of")
	}
	c.lost = func(Message) bool { return false }
	return leader, removed
}

func requireKnowsItLeft(t *testing.T, n *Node) {
	t.Helper()
	if n.mayCampaign() || n.ConfChangeInFlight() || n.Config().IsVoter(n.ID()) {
		t.Fatalf("node %d was removed and still does not know: config %+v, committed %d of %d",
			n.ID(), n.Config(), n.Committed(), n.LastIndex())
	}
}

func TestARemovedNodeThatWasCutOffLearnsOfIt(t *testing.T) {
	for _, compacted := range []bool{false, true} {
		c := newTicking(1, 2, 3)
		leader, removed := removeUnheard(t, c)
		if compacted {
			if err := leader.Compact(leader.Committed(), []byte("state")); err != nil {
				t.Fatal(err)
			}
		}
		term := leader.Term()
		c.run(100)
		requireKnowsItLeft(t, removed)
		requireSameLeader(t, c, leader, term)
		for range 100 {
			c.run(1)
			for _, m := range c.net {
				if m.From == removed.ID() || m.To == removed.ID() {
					t.Fatalf("compacted=%v: there is nothing left to say, and yet %+v", compacted, m)
				}
			}
		}
	}
}

// The commit index is not on disk, so after a restart the node has the entry that
// removed it and does not know that it committed.
func TestARemovedNodeThatRestartsLearnsOfItAgain(t *testing.T) {
	c := newTicking(1, 2, 3)
	leader, others := c.settle(t)
	term, id := leader.Term(), others[0]
	if _, err := leader.ProposeConfChange([]uint64{leader.ID(), others[1]}); err != nil {
		t.Fatal(err)
	}
	c.run(100)
	old := c.nodes[id]
	requireKnowsItLeft(t, old)

	again := New(Config{ID: id, Peers: c.ids, ElectionTick: 10, HeartbeatTick: 2})
	again.Restore(old.Term(), old.VotedFor(), append([]Entry(nil), old.Entries()[1:]...))
	c.nodes[id] = again
	if !again.mayCampaign() {
		t.Fatal("setup: want a node that does not know its removal committed")
	}
	c.run(100)
	requireKnowsItLeft(t, again)
	requireSameLeader(t, c, leader, term)
}

// A node in a newer term refuses the message, and its refusal would depose the
// leader. It is not worth an election.
func TestARemovedNodeInANewerTermIsLeftAlone(t *testing.T) {
	c := newTicking(1, 2, 3)
	leader, removed := removeUnheard(t, c)
	term := leader.Term()
	removed.term = term + 3
	c.run(200)
	requireSameLeader(t, c, leader, term)
}

// Only the leader answers, and only once the change is settled.
func TestWhoTellsARemovedNode(t *testing.T) {
	c := newTicking(1, 2, 3)
	leader, removed := removeUnheard(t, c)
	ask := Message{Type: MsgPreVote, From: removed.ID(), Term: leader.Term() + 1}
	answers := func(n *Node) int {
		n.ReadMessages()
		ask.To = n.ID()
		n.Step(ask)
		return len(n.ReadMessages())
	}
	for _, id := range leader.Config().Voters {
		want := 0
		if id == leader.ID() {
			want = 1
		}
		if got := answers(c.nodes[id]); got != want {
			t.Errorf("node %d (%v) sent %d messages, want %d", id, c.nodes[id].Role(), got, want)
		}
	}
	if _, err := leader.ProposeConfChange([]uint64{leader.ID()}); err != nil {
		t.Fatal(err)
	}
	if got := answers(leader); got != 0 {
		t.Errorf("sent %d messages in the middle of another change", got)
	}
}
