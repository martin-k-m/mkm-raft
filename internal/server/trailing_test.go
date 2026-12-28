package server

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/martin-k-m/quorum/internal/fsm"
	"github.com/martin-k-m/quorum/internal/raft"
	"github.com/martin-k-m/quorum/internal/storage"
)

// A snapshot replaces log entries, and a follower that needs one of those used to
// be sent the whole snapshot, even if it was a single entry behind. These tests use
// the default settings.

// stepCountingSnapshots runs n ticks and returns how many snapshots were sent to id.
func (w *sim) stepCountingSnapshots(n int, id uint64) (sent int) {
	for range n {
		w.step()
		for _, f := range w.net { // with no delays, each message is in here for one tick
			if f.m.To == id && f.m.Type == raft.MsgSnap {
				sent++
			}
		}
	}
	return sent
}

func (w *sim) otherThan(leader *simNode) *simNode {
	for _, n := range w.up() {
		if n != leader {
			return n
		}
	}
	return nil
}

func TestAFollowerAFewEntriesBehindIsNotSentSnapshots(t *testing.T) {
	w := scripted()
	leader := w.runUntilLeader(t, 0)
	slow := w.otherThan(leader)
	w.stepCountingSnapshots(10, slow.id)

	sent, rounds := 0, 20
	before := leader.srv.node.SnapshotIndex()
	for round := range rounds {
		w.side[slow.id] = 1 // it misses two writes, half a threshold
		for i := range 2 {
			w.write(leader, fmt.Sprintf("r%d-%d", round, i))
			sent += w.stepCountingSnapshots(2, slow.id)
		}
		clear(w.side)
		sent += w.stepCountingSnapshots(8, slow.id)
		if got, want := slow.srv.lastApplied, leader.srv.lastApplied; got != want {
			t.Fatalf("round %d: the follower applied %d of %d entries", round, got, want)
		}
	}
	taken := (leader.srv.node.SnapshotIndex() - before) / scriptedThreshold
	if taken < 5 {
		t.Fatalf("the leader took %d snapshots, too few to show anything", taken)
	}
	if sent != 0 {
		t.Errorf("%d snapshots sent in %d rounds to a follower that was never more than two entries behind", sent, rounds)
	}
	if len(w.violations) > 0 {
		t.Error(w.violations)
	}
}

// The same after every node lost power: the entries below the snapshot have to come
// back from the disk, and be the right ones.
func TestAFollowerAFewEntriesBehindIsNotSentASnapshotAfterARestart(t *testing.T) {
	w := scripted()
	leader := w.runUntilLeader(t, 0)
	slow := w.otherThan(leader)
	for i := 0; leader.srv.node.SnapshotIndex() < 3*scriptedThreshold || leader.srv.lastApplied != leader.srv.node.SnapshotIndex()+2; i++ {
		w.write(leader, fmt.Sprintf("a%d", i))
		w.stepCountingSnapshots(5, slow.id)
	}
	w.side[slow.id] = 1
	for i := range 2 {
		w.write(leader, fmt.Sprintf("b%d", i))
		w.stepCountingSnapshots(3, slow.id)
	}
	behind := slow.srv.node.LastIndex()
	for _, n := range w.up() {
		if n != slow && n.srv.node.SnapshotIndex() != behind+2 {
			t.Fatalf("node %d has a snapshot at %d, want %d, two past the follower", n.id, n.srv.node.SnapshotIndex(), behind+2)
		}
	}

	for _, n := range w.up() {
		w.crash(n)
	}
	clear(w.side)
	sent := 0
	for i := 0; w.settled() == nil; i++ {
		if i == 500 {
			t.Fatalf("the cluster did not come back: %v", w.violations)
		}
		sent += w.stepCountingSnapshots(1, slow.id)
	}
	if sent != 0 {
		t.Errorf("%d snapshots sent to a follower that was two entries behind", sent)
	}
	if slow.srv.lastApplied <= behind {
		t.Errorf("the follower is still at %d", slow.srv.lastApplied)
	}
	if len(w.violations) > 0 {
		t.Error(w.violations)
	}
}

// On real files: which entries a restart finds, and what it does to the log.
func TestTrailingEntriesOnDisk(t *testing.T) {
	voters := raft.Configuration{Voters: []uint64{1, 2, 3}}
	snap := &raft.Snapshot{Index: 5, Term: 2, Config: voters, Data: fsm.New().Snapshot()}
	entries := func(term uint64, from, to uint64) (out []raft.Entry) {
		for i := from; i <= to; i++ {
			out = append(out, raft.Entry{Term: term, Index: i})
		}
		return out
	}
	for _, c := range []struct {
		name        string
		log         []raft.Entry
		first, last uint64
	}{
		{"entries on both sides of the snapshot", entries(2, 3, 7), 4, 7},
		// Left by a power cut during the install of a leader's snapshot.
		{"a log that disagrees with the snapshot", entries(1, 3, 7), 6, 5},
		{"a log that disagrees from its first entry on", entries(1, 5, 7), 6, 5},
		{"a log that ends before the snapshot", entries(1, 1, 3), 6, 5},
	} {
		diskCase := func(t *testing.T, trailing int, first uint64) {
			cfg := Config{
				ID: 1, Peers: voters.Voters, Addrs: map[uint64]string{1: "", 2: "", 3: ""}, DataDir: t.TempDir(),
				ElectionTick: 10, HeartbeatTick: 2, SnapshotThreshold: 100, SnapshotTrailing: trailing,
			}
			store, err := storage.Open(filepath.Join(cfg.DataDir, "node-1.log"))
			if err != nil {
				t.Fatal(err)
			}
			for _, err := range []error{store.SaveState(2, 0), store.AppendEntries(c.log...), store.SaveSnapshot(snap), store.Close()} {
				if err != nil {
					t.Fatal(err)
				}
			}
			// More than once: each start must find what the last one did, and no
			// start may take away another entry. In between, the log grows by one.
			for start := range uint64(3) {
				srv, err := New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				n := srv.node
				if n.FirstIndex() != first || n.LastIndex() != c.last+start {
					t.Errorf("start %d: log from %d to %d, want %d to %d", start, n.FirstIndex(), n.LastIndex(), first, c.last+start)
				}
				srv.send = func(raft.Message) {}
				srv.deliver(raft.Message{Type: raft.MsgApp, From: 2, To: 1, Term: 2, LogIndex: n.LastIndex(), LogTerm: 2, Entries: entries(2, n.LastIndex()+1, n.LastIndex()+1)})
				srv.Stop()
			}
		}
		t.Run(c.name, func(t *testing.T) { diskCase(t, 0, c.first) })
		t.Run(c.name+", none kept", func(t *testing.T) { diskCase(t, -1, snap.Index+1) })
	}
}
