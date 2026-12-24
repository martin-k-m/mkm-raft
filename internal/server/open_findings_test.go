package server

import (
	"flag"
	"slices"
	"testing"

	"github.com/martin-k-m/quorum/internal/raft"
)

var openFindings = flag.Bool("quorum.open", false, "also run the tests of problems that are not fixed, which fail")

func skipUnlessOpen(t *testing.T) {
	t.Helper()
	if !*openFindings {
		t.Skip("a known problem with no fix in the code yet; run with -quorum.open to see it")
	}
}

func (w *sim) changeTo(t *testing.T, voters []uint64) *simNode {
	t.Helper()
	for i := 0; i < 1000; i++ {
		l := w.leader()
		if l != nil && !l.srv.node.ConfChangeInFlight() && slices.Equal(l.srv.node.Config().Voters, voters) {
			w.steps(10)
			return l
		}
		if l != nil && !l.srv.node.ConfChangeInFlight() && i%20 == 0 {
			w.run(l, false, func(s *Server) {
				s.changeMembership(confReq{voters: voters, resp: make(chan confResult, 1)}, l.pending)
			})
		}
		w.steps(1)
	}
	t.Fatalf("never reached %v", voters)
	return nil
}

// A node leaves, gets an empty disk, and is started to join again under its old
// id. It has forgotten its votes and its entries. A second node that was cut off
// all along still has the old configuration, in which those two are a majority.
// Together they elect a leader and overwrite entries the cluster committed.
// The answer is a new id for every new disk, which the code cannot check.
func TestReusedIDWithAnEmptyDisk(t *testing.T) {
	skipUnlessOpen(t)
	w := newSim(2)
	w.healing = true
	l := w.runUntilLeader(t, 0)
	w.write(l, "a")
	w.steps(10)
	var others []uint64
	for _, id := range w.voters {
		if id != l.id {
			others = append(others, id)
		}
	}
	stale, reused := others[0], others[1]
	w.side[stale] = 1
	a := []uint64{l.id, reused, 4}
	slices.Sort(a)
	w.changeTo(t, a)
	b := []uint64{l.id, 4, 5}
	slices.Sort(b)
	l = w.changeTo(t, b)
	w.write(l, "b")
	w.steps(10)

	n := w.nodes[reused]
	n.disk, n.srv, n.kept = newSimDisk(w.rng), nil, 0
	delete(w.termShown, reused)
	for k := range w.votedFor {
		if k[0] == reused {
			delete(w.votedFor, k)
		}
	}
	w.voters = b // the documented -voters for a joining node
	w.start(n)
	clear(w.side)
	for i := 0; i < 300 && len(w.violations) == 0; i++ {
		w.step()
		if s := w.nodes[stale].srv; s.node.Role() == raft.Leader {
			w.write(w.nodes[stale], "split")
		}
	}
	for _, x := range w.up() {
		st := x.srv.Status()
		t.Logf("node %d %v term %d applied %d %v", x.id, st.Role, st.Term, st.Applied, st.Config)
	}
	if len(w.violations) > 0 {
		t.Fatal(w.violations)
	}
}

// Nothing reaches the leader, but its heartbeats still go out. The followers
// never start an election, so the whole cluster stops for as long as this lasts.
// The answer is check-quorum together with pre-vote, which this does not have.
func TestOneWayLinkIntoTheLeader(t *testing.T) {
	skipUnlessOpen(t)
	w := scripted()
	l := w.runUntilLeader(t, 0)
	for _, n := range w.up() {
		n.srv.send = func(m raft.Message) {
			if m.To != l.id {
				w.send(m)
			}
		}
	}
	before := l.srv.lastApplied
	w.write(l, "x")
	w.steps(5000)
	t.Logf("after 5000 ticks: leader %d term %d, applied %d -> %d", w.leader().id, w.leader().srv.node.Term(), before, w.leader().srv.lastApplied)
	if w.leader().srv.lastApplied == before {
		t.Fatal("no write can commit, and no other leader is elected")
	}
}
