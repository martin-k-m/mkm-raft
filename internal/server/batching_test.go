package server

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/martin-k-m/quorum/internal/fsm"
	"github.com/martin-k-m/quorum/internal/raft"
)

// Batching folds several proposals into one Step, which means one call now
// assigns several log indices instead of one. Index assignment is what resolves
// a caller's Propose, so getting it wrong would resolve callers against each
// other's entries rather than fail loudly.
//
// The claims are about one leader's log, so a round during which the leader
// changed is thrown away and run again. See docs/BUGS.md §15.
func TestBatchedProposalsGetDistinctIndicesInOrder(t *testing.T) {
	servers := cluster(t, 3, 19960)
	for round := 0; round < 10; round++ {
		if batchRound(t, awaitLeader(t, servers, 5*time.Second), round) {
			return
		}
	}
	t.Fatal("the leader changed during every one of 10 rounds")
}

// batchRound reports whether leader led throughout, and so whether the round
// checked anything.
func batchRound(t *testing.T, leader *Server, round int) bool {
	t.Helper()
	const writers = 64
	before := leader.Status()
	keyOf := func(i int) []byte { return []byte(fmt.Sprintf("batch%d-%d", round, i)) }

	var wg sync.WaitGroup
	errs := make(chan error, writers)
	wg.Add(writers)
	for i := 0; i < writers; i++ {
		go func(i int) {
			defer wg.Done()
			ok, _, err := leader.Propose(fsm.EncodePut(keyOf(i), []byte(fmt.Sprintf("v%d", i))))
			if err != nil {
				errs <- fmt.Errorf("writer %d: %w", i, err)
				return
			}
			if !ok {
				errs <- fmt.Errorf("writer %d: not applied", i)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	after := leader.Status()
	if after.Term != before.Term || before.Role != raft.Leader || after.Role != raft.Leader {
		t.Logf("round %d: the leader changed (term %d to %d), trying again", round, before.Term, after.Term)
		return false
	}
	for err := range errs {
		t.Fatal(err)
	}

	// Every write is present with its own value, which is what a mixed-up index
	// assignment would break.
	for i := 0; i < writers; i++ {
		v, ok := leader.fsm.Get(keyOf(i))
		if !ok {
			t.Fatalf("%s is missing after a concurrent batch", keyOf(i))
		}
		if string(v) != fmt.Sprintf("v%d", i) {
			t.Fatalf("%s = %q, want %q: a caller resolved against another's entry", keyOf(i), v, fmt.Sprintf("v%d", i))
		}
	}

	// Exactly one entry per write. With every write present, that also means no
	// two of them shared an index.
	if grew := after.LastIndex - before.LastIndex; grew != writers {
		t.Fatalf("log grew by %d for %d writes", grew, writers)
	}
	return true
}

// The cap is a cap. MaxBatchSize=1 has to reproduce the un-batched path, which
// is what makes the baseline column in BENCHMARKS.md reproducible rather than
// historical.
func TestBatchSizeOneBehavesLikeTheUnbatchedPath(t *testing.T) {
	ids := []uint64{1}
	addrs := map[uint64]string{1: "127.0.0.1:19970"}
	srv, err := New(Config{
		ID: 1, Peers: ids, Addrs: addrs, DataDir: t.TempDir(),
		ElectionTick: 10, HeartbeatTick: 2, TickInterval: 10 * time.Millisecond,
		MaxBatchSize: 1,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := srv.Serve(); err != nil {
		t.Fatalf("Serve: %v", err)
	}
	defer srv.Stop()
	awaitLeader(t, []*Server{srv}, 5*time.Second)

	const writes = 32
	var wg sync.WaitGroup
	wg.Add(writes)
	for i := 0; i < writes; i++ {
		go func(i int) {
			defer wg.Done()
			srv.Propose(fsm.EncodePut([]byte(fmt.Sprintf("k%d", i)), []byte("v")))
		}(i)
	}
	wg.Wait()

	for i := 0; i < writes; i++ {
		if _, ok := srv.fsm.Get([]byte(fmt.Sprintf("k%d", i))); !ok {
			t.Fatalf("k%d missing with MaxBatchSize=1", i)
		}
	}
}

// A batch arriving at a node that is not the leader must reject every request
// in it, not just the one that opened the batch.
//
// The claim is about a follower of one leader, so a round during which either of
// the two moved on is thrown away and run again.
func TestNonLeaderRejectsTheWholeBatch(t *testing.T) {
	servers := cluster(t, 3, 19980)
	for round := 0; round < 10; round++ {
		if rejectionRound(t, servers, awaitLeader(t, servers, 5*time.Second)) {
			return
		}
	}
	t.Fatal("the leader changed during every one of 10 rounds")
}

// rejectionRound reports whether leader led, and another node followed it,
// throughout, and so whether the round checked anything.
func rejectionRound(t *testing.T, servers []*Server, leader *Server) bool {
	t.Helper()
	var follower *Server
	for _, s := range servers {
		if s.cfg.ID != leader.cfg.ID {
			follower = s
			break
		}
	}
	leaderBefore, followerBefore := leader.Status(), follower.Status()

	const writers = 16
	var wg sync.WaitGroup
	wg.Add(writers)
	rejected := make(chan uint64, writers)
	for i := 0; i < writers; i++ {
		go func(i int) {
			defer wg.Done()
			ok, hint, err := follower.Propose(fsm.EncodePut([]byte(fmt.Sprintf("k%d", i)), []byte("v")))
			if err == nil && !ok {
				rejected <- hint
			}
		}(i)
	}
	wg.Wait()
	close(rejected)

	leaderAfter, followerAfter := leader.Status(), follower.Status()
	term := leaderBefore.Term
	if leaderBefore.Role != raft.Leader || leaderAfter.Role != raft.Leader || followerBefore.Role == raft.Leader ||
		followerBefore.Term != term || followerAfter.Term != term || leaderAfter.Term != term {
		t.Logf("the leader changed (term %d to %d), trying again", term, followerAfter.Term)
		return false
	}

	got := 0
	for hint := range rejected {
		got++
		if hint != raft.None && hint != leader.cfg.ID {
			t.Fatalf("leader hint %d names neither nobody nor the actual leader %d", hint, leader.cfg.ID)
		}
	}
	if got != writers {
		t.Fatalf("%d of %d proposals to a follower were rejected; the rest never resolved", got, writers)
	}
	return true
}
