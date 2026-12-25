package server

import (
	"testing"

	"github.com/martin-k-m/quorum/internal/checker"
	"github.com/martin-k-m/quorum/internal/raft"
)

// Every request has to be answered, also when its entry is thrown away and
// nobody writes again. These use the simulator's cluster with no random faults.

func (w *sim) put(n *simNode, client int, key string) *simCall {
	return w.submit(n, client, checker.Op{Key: key, Type: checker.OpPut, Value: []byte("v")})
}

func (w *sim) requireAnswers(t *testing.T, calls []*simCall) {
	t.Helper()
	for i := 0; i < 300; i++ {
		w.step()
		w.poll()
	}
	waiting := 0
	for _, c := range calls {
		if !c.done {
			waiting++
		}
	}
	if waiting > 0 {
		t.Fatalf("%d of %d requests were never answered", waiting, len(calls))
	}
	if len(w.violations) > 0 {
		t.Fatal(w.violations)
	}
}

// A leader takes four writes while cut off. The next leader appends one entry,
// so the log never again reaches the index of the later three.
func TestRequestsWhoseEntriesWereDiscardedAreAnswered(t *testing.T) {
	w := scripted()
	old := w.runUntilLeader(t, 0)
	for i := 0; i < 5; i++ {
		w.step()
	}
	w.side[old.id] = 1
	var calls []*simCall
	for i := 0; i < 4; i++ {
		calls = append(calls, w.put(old, i, "k"))
	}
	w.runUntilLeader(t, old.srv.node.Term())
	clear(w.side)
	w.requireAnswers(t, calls)
}

// A leader that removes itself stops being told what commits. A write it took
// just before leaving may commit without it, so it must not wait to see that.
func TestALeaderThatRemovedItselfAnswersItsRequests(t *testing.T) {
	w := scripted()
	old := w.runUntilLeader(t, 0)
	for i := 0; i < 5; i++ {
		w.step()
	}
	var rest []uint64
	for _, id := range w.ids {
		if id != old.id {
			rest = append(rest, id)
		}
	}
	w.run(old, false, func(s *Server) {
		s.changeMembership(confReq{voters: rest, resp: make(chan confResult, 1)}, old.pending)
	})
	leaving := func() bool {
		cfg := old.srv.node.Config()
		return !cfg.IsJoint() && !cfg.IsVoter(old.id)
	}
	for i := 0; i < 50 && !leaving(); i++ {
		w.step()
	}
	w.step() // the final configuration entry is one message ahead of the write
	if !leaving() || old.srv.node.Role() != raft.Leader {
		t.Fatalf("setup: node %d is %v with %v, want a leader on its way out", old.id, old.srv.node.Role(), old.srv.node.Config())
	}
	call := w.put(old, 0, "k")
	w.requireAnswers(t, []*simCall{call})
	if old.srv.node.Role() == raft.Leader {
		t.Fatal("the removed node still leads")
	}
}

// A leader takes a write while cut off, and is removed before it comes back. It
// has to hear of that, or the write waits for ever.
func TestANodeRemovedWhileCutOffAnswersItsRequests(t *testing.T) {
	w := scripted()
	old := w.runUntilLeader(t, 0)
	for i := 0; i < 5; i++ {
		w.step()
	}
	w.side[old.id] = 1
	call := w.put(old, 0, "k")
	next := w.runUntilLeader(t, old.srv.node.Term())
	for i := 0; i < 5; i++ {
		w.step()
	}
	var rest []uint64
	for _, id := range w.ids {
		if id != old.id {
			rest = append(rest, id)
		}
	}
	w.run(next, false, func(s *Server) {
		s.changeMembership(confReq{voters: rest, resp: make(chan confResult, 1)}, next.pending)
	})
	for i := 0; i < 50; i++ {
		w.step()
	}
	if cfg := next.srv.node.Config(); next.srv.node.ConfChangeInFlight() || cfg.IsVoter(old.id) {
		t.Fatalf("setup: the removal did not finish: %+v", cfg)
	}
	clear(w.side)
	w.requireAnswers(t, []*simCall{call})
}
