package server

import (
	"math/rand"
	"testing"

	"github.com/martin-k-m/quorum/internal/raft"
)

// A process crash is not a power cut: the operating system keeps what was
// written but never fsynced, and the restarted node reads it back. These tests
// crash the process between a write and its fsync, restart, let the node make a
// promise that rests on what it read back, and only then cut the power.

// processCrashRun returns node 2 booted from disk, and what it has sent.
func processCrashRun(t *testing.T, disk *simDisk) (*Server, *[]raft.Message) {
	t.Helper()
	srv, err := New(Config{
		ID: 2, Peers: []uint64{1, 2, 3}, Addrs: map[uint64]string{1: "sim", 2: "sim", 3: "sim"},
		DataDir: "/data", ElectionTick: simElectionTick, HeartbeatTick: simHeartbeatTick, fs: disk,
	})
	if err != nil {
		t.Fatalf("boot: %v", err)
	}
	sent := &[]raft.Message{}
	srv.send = func(m raft.Message) { *sent = append(*sent, m) }
	return srv, sent
}

// dieAtFsync delivers m and kills the process at the fsync that follows the
// write. The disk keeps the written bytes, because the machine stayed up.
func dieAtFsync(t *testing.T, disk *simDisk, srv *Server, m raft.Message) {
	t.Helper()
	disk.fuse = 1 // the write happens, the fsync does not
	defer func() {
		r := recover()
		if _, ok := r.(powerCut); !ok {
			t.Fatalf("expected the process to die at the fsync, got %v", r)
		}
		if disk.cutDuring != "log fsync" {
			t.Fatalf("died during %q, want the log fsync", disk.cutDuring)
		}
		disk.fuse = -1
	}()
	srv.deliver(m)
}

func requireGranted(t *testing.T, sent []raft.Message, typ raft.MsgType) {
	t.Helper()
	if len(sent) != 1 || sent[0].Type != typ || sent[0].Reject {
		t.Fatalf("want one accepting %v, got %+v", typ, sent)
	}
}

func TestAckedEntrySurvivesProcessCrashThenPowerCut(t *testing.T) {
	lost := 0
	for seed := range int64(20) {
		disk := newSimDisk(rand.New(rand.NewSource(seed)))
		heartbeat := raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 1}
		app := heartbeat
		app.Entries = []raft.Entry{{Term: 1, Index: 1}}

		srv, _ := processCrashRun(t, disk)
		srv.deliver(heartbeat) // the term is durable before the entry arrives
		dieAtFsync(t, disk, srv, app)

		srv, sent := processCrashRun(t, disk)
		srv.deliver(app) // the leader never heard back, so it sends again
		requireGranted(t, *sent, raft.MsgAppResp)

		disk.reboot() // power cut
		srv, _ = processCrashRun(t, disk)
		if srv.node.LastIndex() < 1 {
			lost++
		}
	}
	if lost > 0 {
		t.Fatalf("an acknowledged entry was lost in %d of 20 runs", lost)
	}
}

func TestGrantedVoteSurvivesProcessCrashThenPowerCut(t *testing.T) {
	lost := 0
	for seed := range int64(20) {
		disk := newSimDisk(rand.New(rand.NewSource(seed)))
		ask := raft.Message{Type: raft.MsgVote, From: 1, To: 2, Term: 1}

		srv, _ := processCrashRun(t, disk)
		dieAtFsync(t, disk, srv, ask)

		srv, sent := processCrashRun(t, disk)
		srv.deliver(ask)
		requireGranted(t, *sent, raft.MsgVoteResp)

		disk.reboot()
		srv, _ = processCrashRun(t, disk)
		if srv.node.Term() != 1 || srv.node.VotedFor() != 1 {
			lost++
		}
	}
	if lost > 0 {
		t.Fatalf("a granted vote was forgotten in %d of 20 runs", lost)
	}
}
