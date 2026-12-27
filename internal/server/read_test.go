package server

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/martin-k-m/quorum/internal/checker"
	"github.com/martin-k-m/quorum/internal/fsm"
	"github.com/martin-k-m/quorum/internal/raft"
)

func (w *sim) steps(n int) {
	for i := 0; i < n; i++ {
		w.step()
		w.poll()
	}
}

// The case reads exist to get right: a leader that is cut off still believes it
// leads, while the others elect a new one and move on. Runs on the simulator, so
// it happens the same way every time.
func TestACutOffLeaderNeverAnswersARead(t *testing.T) {
	w := scripted()
	w.mix.patience = 1 << 30
	put := func(n *simNode, v string) {
		c := w.submit(n, 0, checker.Op{Key: "k", Type: checker.OpPut, Value: []byte(v)})
		if w.steps(20); !c.done {
			t.Fatalf("write of %s did not finish", v)
		}
	}
	get := func(n *simNode) *simCall { return w.submit(n, 1, checker.Op{Key: "k", Type: checker.OpGet}) }

	old := w.runUntilLeader(t, 0)
	put(old, "old")
	if c := get(old); true {
		if w.steps(20); !c.ok || string(c.op.ResultValue) != "old" {
			t.Fatalf("healthy read: ok=%v value=%q", c.ok, c.op.ResultValue)
		}
	}

	w.side[old.id] = 1
	// Answers from before the cut are still on their way to it, or it would step
	// down before there is a new leader.
	other := w.voters[0]
	if other == old.id {
		other = w.voters[1]
	}
	for at := range 300 {
		late := raft.Message{Type: raft.MsgAppResp, From: other, To: old.id, Term: old.srv.node.Term(), Disks: w.nodes[other].srv.store.Disks()}
		w.net = append(w.net, simFlight{at: w.tick + at, m: late})
	}
	before := get(old) // asked before there is a newer leader
	leader := w.runUntilLeader(t, old.srv.node.Term())
	put(leader, "new")
	if old.srv.node.Role() != raft.Leader {
		t.Fatal("the old leader noticed, so this shows nothing")
	}
	after := get(old)
	w.steps(200)
	if before.done || after.done {
		t.Fatalf("a cut-off leader answered: %q, %q", before.op.ResultValue, after.op.ResultValue)
	}

	clear(w.side)
	w.steps(50)
	if !before.done || !after.done || before.ok || after.ok {
		t.Fatal("after healing, both reads should have been refused")
	}
	if c := get(leader); true {
		if w.steps(20); !c.ok || string(c.op.ResultValue) != "new" {
			t.Fatalf("read at the new leader: ok=%v value=%q", c.ok, c.op.ResultValue)
		}
	}
	if len(w.violations) > 0 {
		t.Fatal(w.violations)
	}
}

var errRefused = errors.New("read refused")

// Over real sockets: many readers at once get their own answers, and the log
// does not grow.
func TestConcurrentReadsWriteNothing(t *testing.T) {
	servers := cluster(t, 3, 19990)
	for i := 0; i < 8; i++ {
		putThroughLeader(t, servers, fsm.EncodePut([]byte(fmt.Sprintf("read%d", i)), []byte(fmt.Sprint(i))), 5*time.Second)
	}
	leader := awaitLeader(t, servers, 5*time.Second)
	before := leader.Status()

	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				n := (i + j) % 8
				v, found, _, err := leader.Get([]byte(fmt.Sprintf("read%d", n)))
				if err != nil {
					errs <- fmt.Errorf("read%d: %w: %v", n, errRefused, err)
					return
				}
				if !found || string(v) != fmt.Sprint(n) {
					errs <- fmt.Errorf("read%d = %q, found=%v", n, v, found)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	after := leader.Status()
	changed := after.Term != before.Term
	for err := range errs {
		// A wrong value is never excused. A refusal is, if the leader changed.
		if !changed || !errors.Is(err, errRefused) {
			t.Fatal(err)
		}
	}
	if changed {
		t.Skip("the leader changed while reading, so the log may have grown")
	}
	if after.LastIndex != before.LastIndex {
		t.Fatalf("the log grew from %d to %d", before.LastIndex, after.LastIndex)
	}
}
