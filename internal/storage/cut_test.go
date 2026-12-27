package storage

import (
	"bytes"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/martin-k-m/quorum/internal/raft"
)

// damagedLog writes ten entries, spoils the log with damage, and returns the path
// and what is in the file. What the log package prints goes to said.
func damagedLog(t *testing.T, damage func([]byte) []byte) (path string, raw []byte, said *bytes.Buffer) {
	t.Helper()
	path = filepath.Join(t.TempDir(), "node-1.log")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := range uint64(10) {
		if err := s.AppendEntries(raft.Entry{Term: 1, Index: i + 1, Data: []byte("value")}); err != nil {
			t.Fatal(err)
		}
	}
	s.Close()
	if raw, err = os.ReadFile(path); err != nil {
		t.Fatal(err)
	}
	raw = damage(raw)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	said = &bytes.Buffer{}
	log.SetOutput(said)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	return path, raw, said
}

// recovered opens the log and returns how many entries it still has.
func recovered(t *testing.T, fsys FS, path string) int {
	t.Helper()
	n, err := tryRecover(t, fsys, path)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	return n
}

func tryRecover(t *testing.T, fsys FS, path string) (int, error) {
	t.Helper()
	s, err := OpenFS(fsys, path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	_, _, entries, err := s.Recover()
	return len(entries), err
}

var oneRecord = len(encodeEntry(raft.Entry{Term: 1, Index: 1, Data: []byte("value")}))

// lastWrite is where the last of the ten writes of damagedLog starts. Each of them
// is one entry and fills one block.
const lastWrite = 9 * blockSize

// refuses checks that the node does not start on the log, and leaves it alone.
func refuses(t *testing.T, path string, raw []byte) error {
	t.Helper()
	n, err := tryRecover(t, osFS{}, path)
	if err == nil {
		t.Fatalf("it started, with %d entries", n)
	}
	if now, rerr := os.ReadFile(path); rerr != nil || !bytes.Equal(now, raw) {
		t.Fatalf("it refused to start and changed the log anyway (%v)", rerr)
	}
	return err
}

// Ten entries, each synced before the next was written. Damage to any byte of the
// first nine used to drop every entry from there on. Most of a block is padding, all
// alike, so only the start of that is tried.
func TestDamageBeforeTheLastWriteStopsTheStart(t *testing.T) {
	for at := range lastWrite {
		if at%blockSize > oneRecord+20 {
			continue
		}
		t.Run(fmt.Sprint("byte ", at), func(t *testing.T) {
			path, raw, _ := damagedLog(t, func(b []byte) []byte { b[at] ^= 0x80; return b })
			err := refuses(t, path, raw)
			record := at / blockSize * blockSize
			if at%blockSize >= oneRecord {
				record += oneRecord // the padding
			}
			if want := fmt.Sprintf("byte %d ", record); !strings.Contains(err.Error(), want) {
				t.Errorf("the error does not say %q: %v", want, err)
			}
		})
	}
	t.Run("a hole", func(t *testing.T) {
		path, raw, _ := damagedLog(t, func(b []byte) []byte { clear(b[oneRecord/2 : 6*blockSize]); return b })
		refuses(t, path, raw)
	})
}

// noCopyFS has no room for a second copy of the log, so a start writes in place.
type noCopyFS struct{ osFS }

func (noCopyFS) OpenFile(name string, flag int) (File, error) {
	if strings.HasSuffix(name, ".tmp") {
		return nil, errors.New("no room")
	}
	return osFS{}.OpenFile(name, flag)
}

func TestDamageBeforeTheLastWriteStopsAnInPlaceStart(t *testing.T) {
	path, raw, said := damagedLog(t, func(b []byte) []byte { b[blockSize+12] ^= 1; return b })
	n, err := tryRecover(t, noCopyFS{}, path)
	if !strings.Contains(said.String(), "written over in place") {
		t.Fatalf("this start was not in place: %q", said)
	}
	if err == nil {
		t.Fatalf("it started, with %d entries", n)
	}
	if now, rerr := os.ReadFile(path); rerr != nil || !bytes.Equal(now, raw) {
		t.Fatalf("it refused to start and changed the log anyway (%v)", rerr)
	}
}

// The number of a disk is a write of its own too. In a log from an older version it
// is the first write that shows the entries before it were synced.
func TestDamageBeforeADiskNumberStopsTheStart(t *testing.T) {
	path, raw, _ := damagedLog(t, func([]byte) []byte {
		b := encodeEntry(raft.Entry{Term: 1, Index: 1, Data: []byte("value")})
		b[12] ^= 1
		return append(b, encodeDisk(diskRecord{1, 7})...)
	})
	refuses(t, path, raw)
}

// Everything in a compacted log was synced before it became the log.
func TestDamageInACompactedLogStopsTheStart(t *testing.T) {
	path, _, _ := damagedLog(t, func(b []byte) []byte { return b })
	s, err := OpenFS(osFS{}, path)
	if err != nil {
		t.Fatal(err)
	}
	_, _, entries, err := s.Recover()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Compact(5, 1, 0, entries); err != nil {
		t.Fatal(err)
	}
	s.Close()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(encodeState(1, 0))+oneRecord+12] ^= 1 // the second of its five entries
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	refuses(t, path, raw)
}

// One write can hold many entries, and a power cut may keep its end and lose its
// middle. Nobody was promised any of them, so the node has to start.
func TestATornWriteOfManyEntriesDoesNotStopTheStart(t *testing.T) {
	path, _, _ := damagedLog(t, func(b []byte) []byte { return b })
	s, err := OpenFS(osFS{}, path)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path) // the start dropped the padding between the ten
	if err != nil {
		t.Fatal(err)
	}
	var batch []raft.Entry
	for i := range uint64(10) {
		batch = append(batch, raft.Entry{Term: 1, Index: 11 + i, Data: []byte("value")})
	}
	if err := s.AppendEntries(batch...); err != nil {
		t.Fatal(err)
	}
	s.Close()
	whole, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for lost := range 10 {
		torn := bytes.Clone(whole)
		clear(torn[len(before)+lost*oneRecord:][:oneRecord])
		if err := os.WriteFile(path, torn, 0o600); err != nil {
			t.Fatal(err)
		}
		if n := recovered(t, osFS{}, path); n != 10+lost {
			t.Fatalf("entry %d of the write is missing: %d entries recovered, want %d", lost+1, n, 10+lost)
		}
	}
}

// A log from before writes were marked has plain entry records only.
func TestALogFromAnOlderVersionOpens(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node-1.log")
	entry := func(i uint64) raft.Entry { return raft.Entry{Term: 1, Index: i, Data: []byte("value")} }
	raw := encodeState(1, 2)
	for i := range uint64(5) {
		raw = append(raw, encodeEntry(entry(i+1))...)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := OpenFS(osFS{}, path)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, entries, err := s.Recover(); err != nil || len(entries) != 5 {
		t.Fatalf("%d entries, %v", len(entries), err)
	}
	// The next write also covers the entries the old version wrote.
	if err := s.AppendEntries(entry(6)); err != nil {
		t.Fatal(err)
	}
	s.Close()
	if n := recovered(t, osFS{}, path); n != 6 {
		t.Fatalf("%d entries recovered, want 6", n)
	}
	if raw, err = os.ReadFile(path); err != nil {
		t.Fatal(err)
	}
	raw[len(encodeState(1, 2))+oneRecord+12] ^= 1
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	refuses(t, path, raw)
}

// Damage to the last write looks like a crash in the middle of it, so the node
// starts, says what it cut, and keeps those bytes.
func TestWhatRecoveryCutsIsReportedAndKept(t *testing.T) {
	for name, damage := range map[string]func([]byte) []byte{
		"flipped byte":   func(b []byte) []byte { b[lastWrite+12] ^= 1; return b },
		"flipped length": func(b []byte) []byte { b[lastWrite] ^= 0x80; return b },
	} {
		t.Run(name, func(t *testing.T) {
			path, raw, said := damagedLog(t, damage)
			if n := recovered(t, osFS{}, path); n != 9 {
				t.Fatalf("%d entries recovered, want 9", n)
			}
			if want := fmt.Sprintf("cut %d bytes", blockSize); !strings.Contains(said.String(), want) {
				t.Errorf("the log does not say %q: %q", want, said)
			}
			kept, _ := filepath.Glob(path + ".cut-*")
			if len(kept) != 1 {
				t.Fatalf("files with the cut bytes: %v", kept)
			}
			if got, err := os.ReadFile(kept[0]); err != nil || !bytes.Equal(got, raw[lastWrite:]) {
				t.Errorf("%s has %d bytes (%v), not the %d that were cut", kept[0], len(got), err, blockSize)
			}

			// Nothing is wrong with the log now.
			said.Reset()
			if n := recovered(t, osFS{}, path); n != 9 || said.Len() > 0 {
				t.Errorf("second start: %d entries, said %q", n, said)
			}
		})
	}
}

// noRoomFS cannot create the file for the cut bytes.
type noRoomFS struct{ osFS }

func (noRoomFS) OpenFile(name string, flag int) (File, error) {
	if strings.Contains(name, ".cut-") {
		return nil, errors.New("no room")
	}
	return osFS{}.OpenFile(name, flag)
}

// An append that a crash cut short is normal, and a node has to start after one,
// also if the bytes cannot be saved.
func TestTornTailStartsEvenIfItCannotBeSaved(t *testing.T) {
	path, _, said := damagedLog(t, func(b []byte) []byte { return b[:lastWrite+oneRecord-3] })
	if n := recovered(t, noRoomFS{}, path); n != 9 {
		t.Fatalf("%d entries recovered, want 9", n)
	}
	if !strings.Contains(said.String(), "no room") {
		t.Errorf("the log does not say that the bytes were not saved: %q", said)
	}
}
