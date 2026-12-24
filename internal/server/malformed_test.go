package server

import (
	"testing"

	"github.com/martin-k-m/quorum/internal/fsm"
	"github.com/martin-k-m/quorum/internal/raft"
)

// Commands no client of ours sends, but anything that reaches the port can.
var malformed = map[string][]byte{
	"unknown type":                  {9},
	"put with no key length":        {1, 0},
	"put shorter than its key says": {1, 0, 0, 0, 200, 'k'},
}

func unservedNode(t *testing.T) *Server {
	t.Helper()
	srv, err := New(Config{
		ID: 1, Peers: []uint64{1}, Addrs: map[uint64]string{1: "unused"}, DataDir: t.TempDir(),
		ElectionTick: 10, HeartbeatTick: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Stop)
	return srv
}

// The event loop is what appends, so a command is refused in time only if it
// never gets there. This stands in for the loop and counts what arrives.
func TestAMalformedCommandNeverReachesTheLog(t *testing.T) {
	srv := unservedNode(t)
	arrived := make(chan []byte, len(malformed)+1)
	go func() {
		for {
			select {
			case req := <-srv.proposeCh:
				arrived <- req.data
				req.resp <- proposeResult{applied: true}
			case <-srv.stopCh:
				return
			}
		}
	}()
	for name, data := range malformed {
		var reply ProposeReply
		if err := (*rpcFacade)(srv).Propose(ProposeArgs{Data: data}, &reply); err != nil {
			t.Fatal(err)
		}
		if reply.Applied || reply.Err == "" || len(arrived) != 0 {
			t.Errorf("%s: applied=%v err=%q, reached the event loop=%v", name, reply.Applied, reply.Err, len(arrived) != 0)
		}
		for len(arrived) > 0 {
			<-arrived
		}
	}
	if ok, _, err := srv.Propose(fsm.EncodePut([]byte("k"), []byte("v"))); !ok || err != nil {
		t.Fatalf("a good command was refused: ok=%v err=%v", ok, err)
	}
}

// A proposal is a local event. Taken from the peer port it would skip the check
// that Propose makes.
func TestThePeerPortTakesNoProposals(t *testing.T) {
	srv := unservedNode(t)
	for _, typ := range []raft.MsgType{raft.MsgProp, raft.MsgHup} {
		var ack bool
		err := (*rpcFacade)(srv).Step(raft.Message{Type: typ, Entries: []raft.Entry{{Data: []byte{9}}}}, &ack)
		if err == nil || ack || len(srv.inbox) != 0 {
			t.Errorf("%v from a peer: ack=%v err=%v queued=%d", typ, ack, err, len(srv.inbox))
		}
		for len(srv.inbox) > 0 {
			<-srv.inbox
		}
	}
}

// A log written before commands were checked may already hold a bad one. Every
// node has to pass over it, end in the same state, and do so again on replay.
func TestABadEntryAlreadyInTheLogIsSkippedOnEveryNode(t *testing.T) {
	w := scripted()
	w.badCommands = true
	w.threshold = 0 // keep the entries, so that a restart replays them
	for _, n := range w.up() {
		n.srv.cfg.SnapshotThreshold = 0
	}
	leader := w.runUntilLeader(t, 0)
	w.write(leader, "before")
	for _, data := range malformed {
		w.run(leader, false, func(s *Server) {
			s.propose([]proposeReq{{data: data, resp: make(chan proposeResult, 1)}}, leader.pending)
		})
	}
	w.write(leader, "after")

	requireState := func(when string) {
		t.Helper()
		if w.drain() == nil || len(w.violations) > 0 {
			t.Fatalf("%s: the cluster did not agree: %v", when, w.violations)
		}
		for _, id := range w.ids {
			for _, key := range []string{"before", "after"} {
				if _, ok := w.nodes[id].srv.fsm.Get([]byte(key)); !ok {
					t.Fatalf("%s: node %d has no key %q", when, id, key)
				}
			}
		}
	}
	requireState("first apply")
	for _, id := range w.ids {
		w.crash(w.nodes[id])
	}
	requireState("replay")
}
