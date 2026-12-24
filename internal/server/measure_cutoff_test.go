package server

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/martin-k-m/quorum/internal/fsm"
	"github.com/martin-k-m/quorum/internal/raft"
)

// TestMeasureCutOffNode measures what one bad link costs, over real sockets. The
// link is cut inside the sender (Sender.Block), so no packet is lost any other way.
//
// Rejoin: a follower is cut off in both directions for one second, which is five
// to ten election timeouts, and connected again. Counted in the second after that:
// how many new leaders there were, and the longest time between two writes that
// succeeded.
//
// Deaf leader: what the other nodes send to the leader is dropped and what it
// sends arrives. Timed: until a write succeeds, giving up after three seconds.
//
// Killed leader: the leader is stopped. Timed: until a write succeeds.
//
// Each trial is a fresh cluster, left alone for a random time of up to 300 ms
// first. The nodes draw their timeouts from a fixed seed, so without that wait
// every trial would repeat the same one.
func TestMeasureCutOffNode(t *testing.T) {
	requireMeasure(t)
	for _, nodes := range []int{3, 5} {
		t.Run(fmt.Sprintf("nodes=%d", nodes), func(t *testing.T) {
			var gaps, recovered, killed []time.Duration
			elections, disturbed, never := 0, 0, 0
			for range *electionTrials {
				servers, leader, stop := cutOffCluster(t, nodes)
				var cut *Server
				for _, s := range servers {
					if s != leader {
						cut = s
					}
				}
				link(servers, cut, cut.cfg.ID, true)
				time.Sleep(time.Second)
				leader = awaitLeader(t, servers, 5*time.Second)
				term := leader.Status().Term
				link(servers, cut, cut.cfg.ID, false)
				terms, gap := watch(servers, term, time.Second)
				elections += terms
				if terms > 0 {
					disturbed++
				}
				gaps = append(gaps, gap)
				stop()

				servers, leader, stop = cutOffCluster(t, nodes)
				link(servers, nil, leader.cfg.ID, true)
				start := time.Now()
				if commitSoon(servers, 3*time.Second) {
					recovered = append(recovered, time.Since(start))
				} else {
					never++
				}
				stop()

				servers, leader, stop = cutOffCluster(t, nodes)
				leader.Stop()
				start = time.Now()
				if !commitSoon(slices.DeleteFunc(slices.Clone(servers), func(s *Server) bool { return s == leader }), 10*time.Second) {
					t.Fatal("no write within 10s of killing the leader")
				}
				killed = append(killed, time.Since(start))
				stop()
			}
			summarize(t, fmt.Sprintf("killed leader until a write nodes=%d", nodes), killed)
			t.Logf("rejoin nodes=%d: %d new leaders in %d trials, %d trials had one", nodes, elections, *electionTrials, disturbed)
			summarize(t, fmt.Sprintf("rejoin longest gap between writes nodes=%d", nodes), gaps)
			t.Logf("deaf leader nodes=%d: %d of %d trials had no write within 3s", nodes, never, *electionTrials)
			if len(recovered) > 0 {
				summarize(t, fmt.Sprintf("deaf leader until a write nodes=%d", nodes), recovered)
			}
		})
	}
}

func cutOffCluster(t *testing.T, nodes int) (servers []*Server, leader *Server, stop func()) {
	servers = cluster(t, nodes, 24000+nodes*100)
	putThroughLeader(t, servers, fsm.EncodePut([]byte("k"), []byte("v")), 10*time.Second)
	time.Sleep(time.Duration(rand.Int63n(int64(300 * time.Millisecond))))
	return servers, awaitLeader(t, servers, 5*time.Second), func() {
		for _, s := range servers {
			s.Stop()
		}
	}
}

// link cuts or restores what the others send to id, and what from sends to them.
func link(servers []*Server, from *Server, id uint64, cut bool) {
	set := func(s *Server, to uint64) {
		if cut {
			s.Sender().Block(to)
		} else {
			s.Sender().Unblock(to)
		}
	}
	for _, s := range servers {
		if s.cfg.ID != id {
			set(s, id)
			if from != nil {
				set(from, s.cfg.ID)
			}
		}
	}
}

// tryWrite sends one write to the leader of the newest term, for at most 50ms.
func tryWrite(servers []*Server) bool {
	var leader *Server
	for _, s := range servers {
		if st := s.Status(); st.Role == raft.Leader && (leader == nil || st.Term > leader.Status().Term) {
			leader = s
		}
	}
	if leader == nil {
		time.Sleep(time.Millisecond)
		return false
	}
	done := make(chan bool, 1)
	go func() {
		ok, _, err := leader.Propose(fsm.EncodePut([]byte("k"), []byte("v")))
		done <- ok && err == nil
	}()
	select {
	case ok := <-done:
		return ok
	case <-time.After(50 * time.Millisecond):
		return false
	}
}

func commitSoon(servers []*Server, limit time.Duration) bool {
	for start := time.Now(); time.Since(start) < limit; {
		if tryWrite(servers) {
			return true
		}
	}
	return false
}

// watch writes for d and returns the terms after term that had a leader, and the
// longest time without a successful write.
func watch(servers []*Server, term uint64, d time.Duration) (leaders int, gap time.Duration) {
	seen := map[uint64]bool{}
	last := time.Now()
	for start := time.Now(); time.Since(start) < d; {
		if tryWrite(servers) {
			gap = max(gap, time.Since(last))
			last = time.Now()
		}
		for _, s := range servers {
			if st := s.Status(); st.Role == raft.Leader && st.Term > term {
				seen[st.Term] = true
			}
		}
	}
	return len(seen), max(gap, time.Since(last))
}
