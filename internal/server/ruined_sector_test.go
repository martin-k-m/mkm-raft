package server

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/martin-k-m/quorum/internal/raft"
	"github.com/martin-k-m/quorum/internal/storage"
)

// Some drives lose the whole sector they are writing when the power goes. These
// tests use a model of one. No real drive was tested.

// startThenCutPower fills a log with synced entries and restarts on it, with the
// power going at disk operation number step of the start. It returns how many
// entries the next start finds, and whether the first got as far as that step. If
// old is set, the log is from before disks had numbers, and the start adds one.
func startThenCutPower(t *testing.T, seed int64, step, entries int, old bool) (found int, cut bool) {
	t.Helper()
	disk := newSimDisk(rand.New(rand.NewSource(seed)))
	if old {
		oldLog(t, disk, entries)
	} else {
		filledLog(t, disk, entries)
	}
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

// oldLog leaves a log as an older version did: entries, no disk number, no padding.
func oldLog(t *testing.T, disk *simDisk, entries int) {
	t.Helper()
	var old []byte
	for i := range entries {
		one := newSimDisk(disk.rng)
		if err := openLog(t, one, "one.log").AppendEntries(raft.Entry{Term: 1, Index: uint64(i + 1), Data: make([]byte, 100)}); err != nil {
			t.Fatal(err)
		}
		written := one.live["one.log"].data
		old = append(old, written[:8+binary.BigEndian.Uint32(written)]...) // the entry, without the padding
	}
	n := &inode{data: old, synced: slices.Clone(old)}
	disk.live["/data/node-2.log"], disk.durable["/data/node-2.log"] = n, n
}

// Saving the number of a disk must not cost the numbers saved before it.
func TestAPowerCutWhileSavingADiskNumberLosesNothing(t *testing.T) {
	for step := 0; ; step++ {
		reached, lost := false, 0
		for seed := range int64(50) {
			disk := newSimDisk(rand.New(rand.NewSource(seed)))
			s, err := storage.OpenFS(disk, "node.log")
			if err != nil {
				t.Fatal(err)
			}
			if err := s.SaveDisk(2, 20); err != nil {
				t.Fatal(err)
			}
			disk.ruinsSector = true
			disk.fuse = step
			func() {
				defer func() { reached = recover() != nil || reached }()
				_ = s.SaveDisk(1, 10)
			}()
			disk.reboot()
			if s, err = storage.OpenFS(disk, "node.log"); err != nil {
				t.Fatal(err)
			}
			if _, _, _, err := s.Recover(); err != nil || s.Disks()[2] != 20 {
				lost++
			}
		}
		if lost > 0 {
			t.Errorf("power cut at disk operation %d: the first number was lost in %d of 50 runs", step, lost)
		}
		if !reached {
			return
		}
	}
}

// A start used to write the log back over itself. If the power went meanwhile, the
// drive could destroy a sector full of entries that were synced long ago.
func TestAPowerCutDuringAStartLosesNothing(t *testing.T) {
	t.Run("log with a disk number", func(t *testing.T) { cutPowerDuringAStart(t, false) })
	t.Run("log from before disk numbers", func(t *testing.T) { cutPowerDuringAStart(t, true) })
}

func cutPowerDuringAStart(t *testing.T, old bool) {
	t.Helper()
	const entries = 100
	runs, bad := 0, map[string]int{}
	for step := 0; ; step++ {
		reached := false
		for seed := range int64(50) {
			found, cut := startThenCutPower(t, seed, step, entries, old)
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

// A new entry used to go right behind the last one, often into the same sector, so
// the drive could take the last one with it. Now every write has blocks of its own.
func TestAPowerCutDuringAnAppendLosesNothing(t *testing.T) {
	entry := func(i uint64, size int) raft.Entry { return raft.Entry{Term: 1, Index: i, Data: make([]byte, size)} }
	for name, write := range map[string]func(*storage.Storage) error{
		"a small entry": func(s *storage.Storage) error { return s.AppendEntries(entry(4, 0)) },
		"many entries":  func(s *storage.Storage) error { return s.AppendEntries(entry(4, 3000), entry(5, 3000), entry(6, 3000)) },
		"a vote":        func(s *storage.Storage) error { return s.SaveState(2, 3) },
		"a truncation":  func(s *storage.Storage) error { return s.TruncateFrom(4) },
	} {
		for _, sector := range []int{512, 4096} {
			for step := range 2 { // the write, the fsync
				lost := 0
				for seed := range int64(200) {
					disk := newSimDisk(rand.New(rand.NewSource(seed)))
					disk.sector = sector
					s := openLog(t, disk, "node.log")
					for _, err := range []error{
						s.SaveDisk(2, 20), s.SaveState(1, 2), s.AppendEntries(entry(1, 0), entry(2, 5000)), s.AppendEntries(entry(3, 10)),
					} {
						if err != nil {
							t.Fatal(err)
						}
					}
					disk.ruinsSector = true
					cutPowerAt(t, disk, step, func() { _ = write(s) })
					s = openLog(t, disk, "node.log")
					term, vote, log, err := s.Recover()
					before, after := term == 1 && vote == 2, term == 2 && vote == 3
					if err != nil || len(log) < 3 || s.Disks()[2] != 20 || !before && !after {
						lost++
					}
				}
				if lost > 0 {
					t.Errorf("%s, sectors of %d bytes, power cut at operation %d of the write: something synced was lost in %d of 200 runs", name, sector, step, lost)
				}
			}
		}
	}
}

// Still open. A log from an older version ends in the middle of a sector. A start fills
// that sector up, but only if there is room. Otherwise the next write shares it.
func TestAPowerCutDuringTheFirstAppendAfterAStartWithoutRoom(t *testing.T) {
	skipUnlessOpen(t)
	lost := 0
	for seed := range int64(200) {
		disk := newSimDisk(rand.New(rand.NewSource(seed)))
		oldLog(t, disk, 10)
		s := openLog(t, disk, "/data/node-2.log")
		disk.capacity = 1
		disk.capacity = 1 - disk.room() + 1
		if _, _, log, err := s.Recover(); err != nil || len(log) != 10 {
			t.Fatalf("%d entries, %v", len(log), err)
		}
		disk.capacity = 0 // somebody made room
		disk.ruinsSector = true
		cutPowerAt(t, disk, 1, func() { _ = s.AppendEntries(raft.Entry{Term: 1, Index: 11}) })
		if _, _, log, err := openLog(t, disk, "/data/node-2.log").Recover(); err != nil || len(log) < 10 {
			lost++
		}
	}
	if lost > 0 {
		t.Fatalf("an acknowledged entry was lost in %d of 200 runs", lost)
	}
}

func openLog(t *testing.T, disk *simDisk, name string) *storage.Storage {
	t.Helper()
	s, err := storage.OpenFS(disk, name)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// cutPowerAt cuts the power at disk operation number step of event.
func cutPowerAt(t *testing.T, disk *simDisk, step int, event func()) {
	t.Helper()
	disk.fuse = step
	func() {
		defer func() {
			if _, ok := recover().(powerCut); !ok {
				t.Fatalf("the power never went at operation %d", step)
			}
		}()
		event()
	}()
	disk.reboot()
}
