package server

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/martin-k-m/quorum/internal/raft"
	"github.com/martin-k-m/quorum/internal/storage"
)

// Some drives lose the whole sector they are writing when the power goes. These
// tests use a model of one. No real drive was tested.

// startThenCutPower fills a log with synced entries and restarts on it, with the
// power going at disk operation number step of the start. It returns how many
// entries the next start finds, and whether the first got as far as that step.
func startThenCutPower(t *testing.T, seed int64, step, entries int) (found int, cut bool) {
	t.Helper()
	disk := newSimDisk(rand.New(rand.NewSource(seed)))
	filledLog(t, disk, entries)
	disk.ruinsSector = true
	disk.fuse = step
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, cut = r.(powerCut); !cut {
					panic(r)
				}
			}
		}()
		if _, err := New(processConfig(disk)); err != nil {
			t.Fatal(err)
		}
	}()
	disk.reboot()
	s, err := storage.OpenFS(disk, "/data/node-2.log")
	if err != nil {
		t.Fatal(err)
	}
	_, _, log, err := s.Recover()
	if err != nil {
		t.Fatal(err)
	}
	return len(log), cut
}

// A start used to write the log back over itself. If the power went meanwhile, the
// drive could destroy a sector full of entries that were synced long ago.
func TestAPowerCutDuringAStartLosesNothing(t *testing.T) {
	const entries = 100
	runs, bad := 0, map[string]int{}
	for step := 0; ; step++ {
		reached := false
		for seed := range int64(50) {
			found, cut := startThenCutPower(t, seed, step, entries)
			reached = reached || cut
			runs++
			if found != entries {
				bad[fmt.Sprintf("power cut at disk operation %d", step)]++
			}
		}
		if !reached {
			break // the start has no more operations to interrupt
		}
	}
	for where, n := range bad {
		t.Errorf("%s: acknowledged entries were lost in %d of 50 runs", where, n)
	}
	t.Logf("%d runs", runs)
}

// Still open. A new entry goes right behind the last one, often into the same
// sector, so the drive can take the last one with it.
func TestAPowerCutDuringAnAppendLosesNothing(t *testing.T) {
	skipUnlessOpen(t)
	lost := 0
	for seed := range int64(200) {
		disk := newSimDisk(rand.New(rand.NewSource(seed)))
		s, err := storage.OpenFS(disk, "node.log")
		if err != nil {
			t.Fatal(err)
		}
		if err := s.AppendEntries(raft.Entry{Term: 1, Index: 1}); err != nil {
			t.Fatal(err)
		}
		disk.ruinsSector = true
		disk.fuse = 1 // the write happens, the fsync does not
		func() {
			defer func() { _ = recover() }()
			_ = s.AppendEntries(raft.Entry{Term: 1, Index: 2})
		}()
		disk.reboot()
		if s, err = storage.OpenFS(disk, "node.log"); err != nil {
			t.Fatal(err)
		}
		if _, _, log, err := s.Recover(); err != nil || len(log) == 0 {
			lost++
		}
	}
	if lost > 0 {
		t.Fatalf("an acknowledged entry was lost in %d of 200 runs", lost)
	}
}
