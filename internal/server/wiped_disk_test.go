package server

import (
	"fmt"
	"slices"
	"testing"

	"github.com/martin-k-m/quorum/internal/raft"
)

// A node that comes back under its old id with an empty disk has forgotten its
// votes and its entries. Another node that was cut off meanwhile may lack those
// entries too. If the two are a majority, they can elect a leader and overwrite
// what the cluster committed.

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

// wipeSomebody wipes a random node that every other node has heard of. Without that
// condition data can be lost; see TestReplacedDiskNobodyInReachKnew.
func (w *sim) wipeSomebody() {
	id := w.ids[w.rng.Intn(len(w.ids))]
	for _, n := range w.nodes {
		if n.srv == nil || n.srv.store.Disks()[id] == 0 {
			return
		}
	}
	w.note("wipe %d", id)
	w.stats.wiped++
	w.wipe(id)
}

// A node loses its disk in the middle of everything else that goes wrong. The
// voters stay the same, because a change to two voters could not live without it.
func TestSimWipedDisks(t *testing.T) {
	total := simSchedules(t, *simSeeds, func(w *sim) { w.wipes, w.voters = true, w.ids })
	if total.seeds >= 100 && total.wiped == 0 { // one schedule alone may have none
		t.Error("no node lost its disk, so this tested nothing")
	}
}

// wipe gives a node an empty disk and starts it.
func (w *sim) wipe(id uint64) {
	n := w.nodes[id]
	n.disk, n.srv, n.kept = newSimDisk(w.rng), nil, 0
	delete(w.termShown, id)
	for k := range w.votedFor {
		if k[0] == id {
			delete(w.votedFor, k)
		}
	}
	w.wiped = id
	w.start(n)
}

// tryToSplit lets the cluster run, and writes to stale whenever it leads.
func (w *sim) tryToSplit(stale uint64) {
	for i := 0; i < 300 && len(w.violations) == 0; i++ {
		w.step()
		if s := w.nodes[stale].srv; s.node.Role() == raft.Leader {
			w.write(w.nodes[stale], "split")
		}
	}
}

// requireRefused checks that nothing was overwritten, that the wiped node found
// out and stopped, and that the others still take writes.
func (w *sim) requireRefused(t *testing.T) {
	t.Helper()
	if len(w.violations) > 0 {
		t.Fatal(w.violations)
	}
	if !w.wipedStopped {
		t.Fatal("the wiped node is still running")
	}
	clear(w.side)
	w.steps(100)
	l := w.leader()
	if l == nil {
		t.Fatal("the other nodes have no leader")
	}
	before := l.srv.lastApplied
	w.write(l, "after")
	w.steps(20)
	if l.srv.lastApplied <= before || len(w.violations) > 0 {
		t.Fatalf("the other nodes do not commit any more: %v", w.violations)
	}
}

// Three nodes. One is cut off, one of the others gets an empty disk, and then the
// third is cut off instead. If heard is false, the first was cut off from the start.
func replaceADisk(t *testing.T, heard bool) *sim {
	t.Helper()
	w := newSim(0)
	w.healing = true
	stale := uint64(3)
	if !heard {
		w.side[stale] = 1
	}
	l := w.runUntilLeader(t, 0)
	if l.id == stale {
		stale = 1
	}
	w.steps(10)
	w.side[stale] = 1
	w.write(l, "b")
	w.steps(10)
	if l.srv.lastApplied < 2 {
		t.Fatal("the write did not commit")
	}
	clear(w.side)
	w.side[l.id] = 1
	w.wipe(6 - l.id - stale)
	w.tryToSplit(stale)
	return w
}

func TestReplacedDiskUnderTheOldID(t *testing.T) {
	replaceADisk(t, true).requireRefused(t)
}

// Still open. Nobody within reach knows that the wiped node ever had another disk,
// so to them this looks like a cluster that starts for the first time.
func TestReplacedDiskNobodyInReachKnew(t *testing.T) {
	skipUnlessOpen(t)
	replaceADisk(t, false).requireRefused(t)
}

// The same through two membership changes: the node leaves, and is started with an
// empty disk to join again under its old id. The node that was cut off still has
// the old configuration.
func TestReusedIDWithAnEmptyDisk(t *testing.T) {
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

	w.voters = b // the documented -voters for a joining node
	w.wipe(reused)
	clear(w.side)
	w.tryToSplit(stale)
	w.requireRefused(t)
}

// Someone cuts a damaged log by hand to make the node start (docs/BUGS.md §37). The
// disk's number is the first record here. Without it, this is another disk.
func TestALogCutByHand(t *testing.T) {
	const number = 25 // bytes in the record with the disk's number
	for _, c := range []struct {
		name  string
		at    int
		stops bool
	}{{"before the number", 0, true}, {"after the number", number, false}} {
		t.Run(c.name, func(t *testing.T) {
			w := newSimWith(0, func(w *sim) { w.threshold = 100 }) // no compaction, which would move the number
			w.healing = true
			l := w.runUntilLeader(t, 0)
			w.write(l, "a")
			w.steps(20)
			n := w.nodes[l.id%3+1]
			before := n.srv.store.Disks()[n.id]
			n.srv = nil
			log := n.disk.live[fmt.Sprintf("/data/node-%d.log", n.id)]
			log.data, log.synced = log.data[:c.at:c.at], log.data[:c.at:c.at]
			w.wiped = n.id // allowed to stop
			w.start(n)
			if kept := n.srv.store.Disks()[n.id] == before; kept == c.stops {
				t.Fatalf("the disk has its old number: %v", kept)
			}
			w.steps(100)
			if w.wipedStopped != c.stops {
				t.Fatalf("the node stopped: %v, want %v", w.wipedStopped, c.stops)
			}
		})
	}
}
