package server

import (
	"fmt"
	"strings"
	"testing"

	"github.com/martin-k-m/quorum/internal/checker"
	"github.com/martin-k-m/quorum/internal/fsm"
	"github.com/martin-k-m/quorum/internal/raft"
)

// The random schedules hit every step of a snapshot write sooner or later.
// These tests do it on purpose: one scripted history, repeated once for each
// disk operation, with power cut at that operation.

const scriptedThreshold = 4

// scripted is a three node cluster with no random faults, loss or delay.
func scripted() *sim {
	w := newSim(0)
	w.healing = true
	w.threshold = scriptedThreshold
	for _, n := range w.up() {
		n.srv.cfg.SnapshotThreshold = scriptedThreshold
	}
	return w
}

// divergedFollower builds the hardest case for an install: a node that was
// leader, was cut off holding entries nobody else has, and is now so far behind
// that the new leader has compacted past them.
func divergedFollower(t *testing.T) (*sim, *simNode) {
	t.Helper()
	w := scripted()
	old := w.runUntilLeader(t, 0)
	for i := 0; i < 3; i++ {
		w.write(old, fmt.Sprintf("a%d", i))
		w.step()
	}
	for i := 0; i < 5; i++ {
		w.step()
	}

	w.side[old.id] = 1
	for i := 0; i < 3; i++ {
		w.write(old, fmt.Sprintf("lost%d", i)) // appended, never committed
	}
	leader := w.runUntilLeader(t, old.srv.node.Term())
	for i := 0; i < 4*scriptedThreshold; i++ {
		w.write(leader, fmt.Sprintf("b%d", i))
		w.step()
		w.step()
	}
	if leader.srv.node.SnapshotIndex() <= old.srv.node.LastIndex() {
		t.Fatalf("the leader compacted to %d, not past the cut-off node's log at %d",
			leader.srv.node.SnapshotIndex(), old.srv.node.LastIndex())
	}
	return w, old
}

// runUntilLeader runs until a node outside the cut-off group leads a term
// after afterTerm.
func (w *sim) runUntilLeader(t *testing.T, afterTerm uint64) *simNode {
	t.Helper()
	for i := 0; i < 500; i++ {
		w.step()
		for _, n := range w.up() {
			if n.srv.node.Role() == raft.Leader && n.srv.node.Term() > afterTerm && w.side[n.id] == 0 {
				return n
			}
		}
	}
	t.Fatal("no leader")
	return nil
}

func (w *sim) write(n *simNode, key string) {
	resp := make(chan proposeResult, 1)
	data := fsm.EncodePut([]byte(key), []byte("v"))
	w.run(n, false, func(s *Server) { s.propose([]proposeReq{{data: data, resp: resp}}, n.pending) })
}

// installSteps is every disk operation between receiving a snapshot and having
// it installed, in order. A node's own compaction does the same ten.
var installSteps = []string{
	"snapshot create", "snapshot write", "snapshot fsync", "snapshot rename", "directory fsync",
	"log rewrite create", "log rewrite write", "log rewrite fsync", "log rewrite rename", "directory fsync",
}

func TestSimPowerCutAtEveryStepOfASnapshotInstall(t *testing.T) {
	for k, want := range installSteps {
		w, behind := divergedFollower(t)
		behind.disk.aim = k
		clear(w.side)
		for i := 0; i < 300 && behind.srv != nil; i++ {
			w.step()
		}
		if behind.srv != nil || behind.disk.cutDuring != want {
			t.Fatalf("step %d: cut at %q, want %q", k, behind.disk.cutDuring, want)
		}

		what := fmt.Sprintf("power cut at step %d, %s", k, want)
		leader := w.drain()
		if leader == nil {
			t.Fatalf("%s: the cluster did not converge; %v", what, w.violations)
		}
		// Committed writes are readable and the discarded ones are not.
		for _, key := range []string{"a0", "a2", "b0", "b15", "lost0"} {
			c := w.submit(leader, 0, checker.Op{Key: key, Type: checker.OpGet})
			for i := 0; i < 50 && !c.done; i++ {
				w.step()
				w.poll()
			}
			if !c.done {
				t.Fatalf("%s: read of %q was not answered", what, key)
			}
			found := w.history[len(w.history)-1].ResultFound
			if found != !strings.HasPrefix(key, "lost") {
				t.Fatalf("%s: read of %q: found=%v", what, key, found)
			}
		}
		if len(w.violations) > 0 {
			t.Fatalf("%s: %s", what, strings.Join(w.violations, "\n    "))
		}
	}
}

func TestSimPowerCutAtEveryStepOfACompaction(t *testing.T) {
	for k, want := range installSteps {
		w := scripted()
		leader := w.runUntilLeader(t, 0)
		leader.disk.aim = k
		for i := 0; i < 4*scriptedThreshold && leader.srv != nil; i++ {
			w.write(leader, fmt.Sprintf("a%d", i))
			w.step()
		}
		if leader.srv != nil || leader.disk.cutDuring != want {
			t.Fatalf("step %d: cut at %q, want %q", k, leader.disk.cutDuring, want)
		}
		if w.drain() == nil || len(w.violations) > 0 {
			t.Fatalf("power cut at step %d, %s: %v", k, want, w.violations)
		}
	}
}
