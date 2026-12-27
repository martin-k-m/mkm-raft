package server

import (
	"math/rand"
	"testing"

	"github.com/martin-k-m/quorum/internal/raft"
)

// A disk that returns errors, as opposed to one that loses power. The node stops
// at the first error, which is right. These tests are about the restart.

func TestSimDiskErrors(t *testing.T) {
	simSchedules(t, *simSeeds, func(w *sim) { w.diskErrors = true })
}

// Seven machines, one to six of them voting at first, batches of several writes.
func TestSimWideClusters(t *testing.T) {
	simSchedules(t, *simSeeds, func(w *sim) { w.wide = true })
}

// Room for about two of the simulator's writes in a message, so a node that is
// behind catches up in many pieces.
func TestSimSmallMessages(t *testing.T) {
	// A quarter of the schedules, since each takes several times as long.
	simSchedules(t, *simSeeds/4, func(w *sim) { w.maxMessage, w.wide, w.threshold = 30, w.seed%2 == 0, w.threshold*4 })
}

func TestSimWideClustersWithDiskErrors(t *testing.T) {
	simSchedules(t, *simSeeds, func(w *sim) { w.wide, w.diskErrors = true, true })
}

// One read error while a node starts must not cost it the log. Recovery used to
// take any read error for the torn end of the file, and cut the file there.
func TestReadErrorDuringRecoveryKeepsTheLog(t *testing.T) {
	disk := newSimDisk(rand.New(rand.NewSource(1)))
	srv, sent := processCrashRun(t, disk)
	app := raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 1}
	for i := uint64(1); i <= 10; i++ {
		app.Entries = append(app.Entries, raft.Entry{Term: 1, Index: i})
	}
	srv.deliver(app)
	requireGranted(t, *sent, raft.MsgAppResp)

	for k := range 60 {
		disk.failIn, disk.failed = k, false
		srv, err := New(srv.cfg)
		hit := disk.failed
		disk.failIn = -1
		if err == nil && srv.node.LastIndex() != 10 {
			t.Fatalf("operation %d failed and the node started anyway, with %d of its 10 acknowledged entries", k, srv.node.LastIndex())
		}
		if again, err := New(processConfig(disk)); err != nil || again.node.LastIndex() != 10 {
			t.Fatalf("operation %d failed once, and the next start found the log damaged: %v", k, err)
		}
		if !hit {
			return // every operation of a start has had its turn
		}
	}
}

// After a failed fsync Linux keeps the bytes readable and reports the next fsync
// of the same file as fine, though they never reached the disk. So a node that
// died on a failed fsync cannot trust what it reads back, even after a new fsync.
func TestAckedEntrySurvivesAFailedFsyncThenPowerCut(t *testing.T) {
	disk := newSimDisk(rand.New(rand.NewSource(1)))
	heartbeat := raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 1}
	app := heartbeat
	app.Entries = []raft.Entry{{Term: 1, Index: 1}}
	srv, _ := processCrashRun(t, disk)
	srv.deliver(heartbeat)
	failNextFsync(t, disk, func() { srv.deliver(app) })

	srv, sent := processCrashRun(t, disk)
	srv.deliver(app)
	requireGranted(t, *sent, raft.MsgAppResp)
	disk.reboot()
	if srv, _ = processCrashRun(t, disk); srv.node.LastIndex() < 1 {
		t.Fatal("an acknowledged entry was lost")
	}
}

func TestGrantedVoteSurvivesAFailedFsyncThenPowerCut(t *testing.T) {
	disk := newSimDisk(rand.New(rand.NewSource(1)))
	ask := raft.Message{Type: raft.MsgVote, From: 1, To: 2, Term: 1}
	srv, _ := processCrashRun(t, disk)
	failNextFsync(t, disk, func() { srv.deliver(ask) })

	srv, sent := processCrashRun(t, disk)
	srv.deliver(ask)
	requireGranted(t, *sent, raft.MsgVoteResp)
	disk.reboot()
	if srv, _ = processCrashRun(t, disk); srv.node.VotedFor() != 1 {
		t.Fatal("a granted vote was forgotten, so this node can vote twice in one term")
	}
}

// failNextFsync runs event, whose write succeeds and whose fsync does not. The
// node has to stop there.
func failNextFsync(t *testing.T, disk *simDisk, event func()) {
	t.Helper()
	disk.failIn = 1
	defer func() {
		if recover() == nil || !disk.failed {
			t.Fatal("the node carried on after a failed fsync")
		}
		disk.failIn, disk.failed = -1, false
	}()
	event()
}

func processConfig(disk *simDisk) Config {
	return Config{
		ID: 2, Peers: []uint64{1, 2, 3}, Addrs: map[uint64]string{1: "sim", 2: "sim", 3: "sim"},
		DataDir: "/data", ElectionTick: simElectionTick, HeartbeatTick: simHeartbeatTick, fs: disk,
	}
}

// filledLog boots a node and gives it entries in its log, all acknowledged.
func filledLog(t *testing.T, disk *simDisk, entries int) raft.Message {
	t.Helper()
	srv, sent := processCrashRun(t, disk)
	app := raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 1}
	for i := range entries {
		app.Entries = append(app.Entries, raft.Entry{Term: 1, Index: uint64(i + 1), Data: make([]byte, 100)})
	}
	srv.deliver(app)
	requireGranted(t, *sent, raft.MsgAppResp)
	return app
}

// Without room for a second copy of the log a node still starts, by writing the
// log over in place.
func TestANodeStartsOnAnAlmostFullDisk(t *testing.T) {
	disk := newSimDisk(rand.New(rand.NewSource(1)))
	filledLog(t, disk, 100)
	disk.capacity = 1
	disk.capacity = 1 - disk.room() + 200 // the log fits, and little more
	srv, err := New(processConfig(disk))
	if err != nil {
		t.Fatalf("it does not start: %v", err)
	}
	if srv.node.LastIndex() != 100 {
		t.Fatalf("it started with %d of 100 entries", srv.node.LastIndex())
	}
}

// A compaction that runs out of room must not leave its half written file behind.
// That would keep the disk full.
func TestACompactionThatFindsNoRoomGivesItBack(t *testing.T) {
	disk := newSimDisk(rand.New(rand.NewSource(1)))
	filledLog(t, disk, 100)
	srv, _ := processCrashRun(t, disk)
	disk.capacity = 1
	disk.capacity = 1 - disk.room() + 200
	before := disk.room()
	if err := srv.store.Compact(0, 1, 0, srv.node.Entries()[1:]); err == nil {
		t.Fatal("there was no room for this")
	}
	if err := srv.store.SaveSnapshot(&raft.Snapshot{Index: 1, Term: 1, Data: make([]byte, 1000)}); err == nil {
		t.Fatal("there was no room for this either")
	}
	if disk.room() != before {
		t.Fatalf("%d bytes were free and now %d are", before, disk.room())
	}
}

// Where a directory cannot be synced, a start is only safe if the rename that puts
// the copied log into place is durable by itself, which this project asks of
// Windows. Otherwise a later power cut takes everything written since.
func TestAStartWithoutDirectorySyncKeepsLaterEntries(t *testing.T) {
	lost := 0
	for seed := range int64(200) {
		disk := newSimDisk(rand.New(rand.NewSource(seed)))
		filledLog(t, disk, 3)
		disk.noDirSync, disk.durableRename = true, true

		srv, sent := processCrashRun(t, disk) // a plain restart
		srv.deliver(raft.Message{
			Type: raft.MsgApp, From: 1, To: 2, Term: 1, LogIndex: 3, LogTerm: 1,
			Entries: []raft.Entry{{Term: 1, Index: 4}},
		})
		requireGranted(t, *sent, raft.MsgAppResp)
		disk.reboot() // power cut
		if srv, _ = processCrashRun(t, disk); srv.node.LastIndex() != 4 {
			lost++
		}
	}
	if lost > 0 {
		t.Fatalf("an acknowledged entry was lost in %d of 200 runs", lost)
	}
}
