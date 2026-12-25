package server

import (
	"math/rand"
	"testing"

	"github.com/martin-k-m/quorum/internal/raft"
	"github.com/martin-k-m/quorum/internal/storage"
)

// Windows cannot sync a directory, so there a compaction is only safe if the
// rename itself is durable when it returns. Both halves are checked: that it is
// enough, and that the test notices when it is missing.
func TestCompactionWithoutDirectorySyncNeedsADurableRename(t *testing.T) {
	if lost := compactThenCutPower(t, true); lost > 0 {
		t.Errorf("durable rename: an acknowledged entry or the snapshot was lost in %d of 200 runs", lost)
	}
	if lost := compactThenCutPower(t, false); lost == 0 {
		t.Error("plain rename: nothing was lost, so this test cannot see the bug")
	} else {
		t.Logf("plain rename: an acknowledged entry or the snapshot was lost in %d of 200 runs", lost)
	}
}

func compactThenCutPower(t *testing.T, durableRename bool) (lost int) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for seed := range int64(200) {
		disk := newSimDisk(rand.New(rand.NewSource(seed)))
		s, err := storage.OpenFS(disk, "node.log") // its name is durable
		must(err)
		disk.noDirSync, disk.durableRename = true, durableRename

		entry := func(i uint64) raft.Entry { return raft.Entry{Term: 1, Index: i} }
		must(s.SaveState(1, 1))
		must(s.AppendEntries(entry(1), entry(2), entry(3)))
		must(s.SaveSnapshot(&raft.Snapshot{Index: 2, Term: 1, Config: raft.Configuration{Voters: []uint64{1}}}))
		must(s.Compact(2, 1, 1, []raft.Entry{entry(3)}))
		must(s.AppendEntries(entry(4))) // synced, so acknowledged
		disk.reboot()                   // power cut

		s, err = storage.OpenFS(disk, "node.log")
		must(err)
		snap, err := s.LoadSnapshot()
		must(err)
		_, _, entries, err := s.Recover()
		must(err)
		if snap == nil || len(entries) == 0 || entries[len(entries)-1].Index != 4 {
			lost++
		}
	}
	return lost
}
