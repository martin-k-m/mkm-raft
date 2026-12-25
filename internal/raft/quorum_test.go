package raft

import (
	"slices"
	"testing"
)

// Check-quorum and pre-vote; see docs/DECISIONS.md §10. These run a small cluster
// on ticks, with links that can fail in one direction only.

type ticking struct {
	nodes map[uint64]*Node
	ids   []uint64
	net   []Message
	lost  func(m Message) bool
}

func newTicking(ids ...uint64) *ticking {
	c := &ticking{nodes: map[uint64]*Node{}, ids: ids, lost: func(Message) bool { return false }}
	for _, id := range ids {
		c.nodes[id] = New(Config{ID: id, Peers: ids, ElectionTick: 10, HeartbeatTick: 2})
	}
	return c
}

// run ticks every node. A message takes one tick to arrive.
func (c *ticking) run(ticks int) {
	for range ticks {
		due := c.net
		c.net = nil
		for _, m := range due {
			if n := c.nodes[m.To]; n != nil && !c.lost(m) {
				n.Step(m)
			}
		}
		for _, id := range c.ids {
			c.nodes[id].Tick()
			c.net = append(c.net, c.nodes[id].ReadMessages()...)
		}
	}
}

// leader is the leader of the newest term, or nil.
func (c *ticking) leader() (best *Node) {
	for _, id := range c.ids {
		if n := c.nodes[id]; n.Role() == Leader && (best == nil || n.Term() > best.Term()) {
			best = n
		}
	}
	return best
}

func (c *ticking) settle(t *testing.T) (leader *Node, others []uint64) {
	t.Helper()
	c.run(200)
	if leader = c.leader(); leader == nil {
		t.Fatal("no leader")
	}
	for _, id := range c.ids {
		if id != leader.ID() {
			others = append(others, id)
		}
	}
	return leader, others
}

func (c *ticking) write(n *Node) {
	n.Step(Message{Type: MsgProp, Entries: []Entry{{Data: []byte("w")}}})
}

func cutOff(id uint64) func(Message) bool {
	return func(m Message) bool { return m.From == id || m.To == id }
}

func requireSameLeader(t *testing.T, c *ticking, was *Node, term uint64) {
	t.Helper()
	if now := c.leader(); now != was || now.Term() != term {
		t.Fatalf("node %d led term %d, and now %+v", was.ID(), term, roles(c))
	}
}

func roles(c *ticking) (out []string) {
	for _, id := range c.ids {
		n := c.nodes[id]
		out = append(out, n.Role().String()+" in term "+string(rune('0'+n.Term()%10)))
	}
	return out
}

func TestANodeThatWasCutOffRejoinsWithoutAnElection(t *testing.T) {
	c := newTicking(1, 2, 3)
	leader, others := c.settle(t)
	term := leader.Term()
	c.lost = cutOff(others[0])
	c.run(500)
	c.write(leader)
	c.lost = func(Message) bool { return false }
	c.run(100)
	requireSameLeader(t, c, leader, term)
	if got := c.nodes[others[0]]; got.Committed() != leader.Committed() || got.Term() != term {
		t.Fatalf("it has %d of %d entries, in term %d of %d", got.Committed(), leader.Committed(), got.Term(), term)
	}
}

// It hears nobody and everybody hears it.
func TestADeafNodeStartsNoElection(t *testing.T) {
	c := newTicking(1, 2, 3, 4, 5)
	leader, others := c.settle(t)
	term := leader.Term()
	c.lost = func(m Message) bool { return m.To == others[0] }
	c.run(1000)
	requireSameLeader(t, c, leader, term)
}

// It loses only the leader. The others hear it and could vote for it, and say no
// because they still hear the leader.
func TestANodeThatLosesOnlyTheLeaderStartsNoElection(t *testing.T) {
	c := newTicking(1, 2, 3, 4, 5)
	leader, others := c.settle(t)
	term := leader.Term()
	c.lost = func(m Message) bool { return m.From == leader.ID() && m.To == others[0] }
	c.run(1000)
	requireSameLeader(t, c, leader, term)
}

// The leader hears nobody and everybody hears it. This stopped the whole cluster.
func TestADeafLeaderIsReplaced(t *testing.T) {
	c := newTicking(1, 2, 3)
	old, _ := c.settle(t)
	c.lost = func(m Message) bool { return m.To == old.ID() }
	c.run(100)
	leader := c.leader()
	if leader == nil || leader == old || old.Role() == Leader {
		t.Fatalf("100 ticks later: %v", roles(c))
	}
	before, term := leader.Committed(), leader.Term()
	c.write(leader)
	c.run(1000)
	requireSameLeader(t, c, leader, term) // the deaf node must not depose it
	if leader.Committed() == before {
		t.Fatal("the new leader cannot commit")
	}
}

func TestALeaderWithoutAMajorityStepsDown(t *testing.T) {
	c := newTicking(1, 2, 3, 4, 5)
	leader, others := c.settle(t)
	cut := []uint64{leader.ID(), others[0]} // two of five
	c.lost = func(m Message) bool { return slices.Contains(cut, m.From) != slices.Contains(cut, m.To) }
	c.run(25)
	if leader.Role() == Leader {
		t.Fatal("it still leads after two election timeouts without a majority")
	}
}

// Losing a minority changes nothing.
func TestALeaderWithAMajorityStays(t *testing.T) {
	c := newTicking(1, 2, 3, 4, 5)
	leader, others := c.settle(t)
	term := leader.Term()
	c.lost = func(m Message) bool { return slices.Contains(others[:2], m.From) || slices.Contains(others[:2], m.To) }
	c.run(1000)
	requireSameLeader(t, c, leader, term)
}

// During a membership change the leader needs a majority of both sets of voters.
func TestAJointLeaderNeedsBothMajorities(t *testing.T) {
	c := newTicking(1, 2, 3, 4, 5)
	for id, n := range c.nodes {
		n.base = Configuration{Voters: []uint64{1, 2, 3}}
		n.recomputeConfig()
		_ = id
	}
	leader, _ := c.settle(t)
	if _, err := leader.ProposeConfChange([]uint64{leader.ID(), 4, 5}); err != nil {
		t.Fatal(err)
	}
	c.lost = func(m Message) bool { // only the new voters are left
		old := func(id uint64) bool { return id <= 3 && id != leader.ID() }
		return old(m.From) || old(m.To)
	}
	c.run(30)
	if leader.Role() == Leader {
		t.Fatal("it leads without a majority of the old voters")
	}
}

// The node with the newest log can be behind in terms, for example after others
// held elections without it. It has to learn the term to ever win.
func TestANodeBehindInTermsCanStillWin(t *testing.T) {
	c := newTicking(1, 2, 3)
	leader, others := c.settle(t)
	c.lost = func(Message) bool { return true }
	c.write(leader) // only the leader has this entry
	c.run(1)
	for _, id := range others {
		c.nodes[id].becomeFollower(leader.Term()+5, None)
	}
	c.lost = func(Message) bool { return false }
	c.run(400)
	now := c.leader()
	if now == nil || now.Committed() != now.LastIndex() {
		t.Fatalf("no working leader: %v", roles(c))
	}
}

// Asking a node with an older log would start elections that cannot be won.
func TestPreVoteAnswers(t *testing.T) {
	ask := func(term, index, logTerm uint64) (*Node, Message) {
		n := New(Config{ID: 1, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 2})
		n.Restore(5, None, []Entry{{Term: 4, Index: 1}, {Term: 5, Index: 2}})
		n.Step(Message{Type: MsgPreVote, From: 2, To: 1, Term: term, LogIndex: index, LogTerm: logTerm})
		return n, n.ReadMessages()[0]
	}
	for _, c := range []struct {
		name                 string
		term, index, logTerm uint64
		yes                  bool
		answerTerm           uint64
	}{
		{"same log", 6, 2, 5, true, 6},
		{"newer log", 9, 1, 6, true, 9},
		{"shorter log", 6, 1, 5, false, 5},
		{"older log", 9, 7, 4, false, 5},
		{"behind in terms", 4, 9, 9, false, 5},
		{"our own term", 5, 9, 9, false, 5},
	} {
		n, got := ask(c.term, c.index, c.logTerm)
		if got.Type != MsgPreVoteResp || got.Reject == c.yes || got.Term != c.answerTerm {
			t.Errorf("%s: answered %+v", c.name, got)
		}
		if n.Term() != 5 || n.VotedFor() != None {
			t.Errorf("%s: being asked changed the term to %d and the vote to %d", c.name, n.Term(), n.VotedFor())
		}
	}
}

// New voters count at once and have not had time to answer yet. Whenever the change
// comes, the leader has to survive it.
func TestAMembershipChangeDoesNotDeposeTheLeader(t *testing.T) {
	for wait := range 12 {
		c := newTicking(1, 2, 3, 4, 5)
		for _, n := range c.nodes {
			n.base = Configuration{Voters: []uint64{1, 2, 3}}
			n.recomputeConfig()
		}
		leader, _ := c.settle(t)
		term := leader.Term()
		c.run(wait)
		if _, err := leader.ProposeConfChange([]uint64{leader.ID(), 4, 5}); err != nil {
			t.Fatal(err)
		}
		c.run(40)
		requireSameLeader(t, c, leader, term)
		if leader.ConfChangeInFlight() {
			t.Fatal("the change did not finish")
		}
	}
}

// docs/BUGS.md §13: a node that missed a membership change does not know a voter
// that was added since. If that voter has the newer log it has to be answered, or
// a cluster that needs both of them never elects anyone. If it has not, silence is
// what keeps a removed node from disturbing the others.
func TestAStrangerIsAnsweredOnlyIfItsLogIsNewer(t *testing.T) {
	for _, kind := range []MsgType{MsgPreVote, MsgVote} {
		for index, answered := range map[uint64]bool{1: false, 2: false, 3: true} {
			n := New(Config{ID: 1, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 2})
			n.Restore(1, None, []Entry{{Term: 1, Index: 1}, {Term: 1, Index: 2}})
			n.Step(Message{Type: kind, From: 4, To: 1, Term: 2, LogIndex: index, LogTerm: 1})
			got := n.ReadMessages()
			if (len(got) == 1) != answered || answered && got[0].Reject {
				t.Errorf("%v from a stranger whose log ends at %d of 2: answered %+v", kind, index, got)
			}
			if !answered && n.Term() != 1 {
				t.Errorf("%v from a stranger moved the term to %d", kind, n.Term())
			}
		}
	}
}
