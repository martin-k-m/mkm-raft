package storage

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/martin-k-m/quorum/internal/raft"
)

// Every write has to end with its block. Then the next one cannot touch a block that
// holds something synced, and a drive that destroys what it is writing cannot take it.
func TestTheLogAlwaysEndsWithAWholeBlock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node-1.log")
	s, err := OpenFS(osFS{}, path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { s.Close() }()
	var now []byte // what is in the log
	whole := func(what string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if now, err = os.ReadFile(path); err != nil || len(now) == 0 || len(now)%blockSize != 0 {
			t.Fatalf("after %s the log has %d bytes (%v), which is not whole blocks", what, len(now), err)
		}
	}
	entries := uint64(0)
	add := func(size int) {
		t.Helper()
		before := now
		entries++
		whole("an entry", s.AppendEntries(raft.Entry{Term: 1, Index: entries, Data: make([]byte, size)}))
		if !bytes.HasPrefix(now, before) {
			t.Fatal("an append changed what was there")
		}
	}
	restart := func(fsys FS) {
		t.Helper()
		s.Close()
		if s, err = OpenFS(fsys, path); err != nil {
			t.Fatal(err)
		}
		_, _, got, err := s.Recover()
		whole("a start", err)
		if uint64(len(got)) != entries {
			t.Fatalf("%d entries recovered, want %d", len(got), entries)
		}
	}

	add(0)
	// Around the size where the gap is too small for a record.
	for gap := range 12 {
		add(blockSize - len(encodeEntry(raft.Entry{})) - gap)
	}
	add(3 * blockSize)
	whole("a vote", s.SaveState(1, 2))
	whole("a disk number", s.SaveDisk(1, 7))
	whole("a truncation", s.TruncateFrom(entries+1))
	restart(noCopyFS{})
	padded := len(now)
	restart(osFS{})
	if len(now) >= padded {
		t.Fatalf("a start did not drop the padding: %d bytes, then %d", padded, len(now))
	}
	add(1)
	whole("a compaction", s.Compact(0, 1, 2, []raft.Entry{{Term: 1, Index: 1}}))
	entries = 1
	add(1)
	restart(osFS{})
}

// unpadded is a log with four entries as an older version left it.
func unpadded() []byte {
	var b []byte
	for i := range uint64(4) {
		b = append(b, encodeFirstEntry(raft.Entry{Term: 1, Index: i + 1, Data: []byte("value")})...)
	}
	return b
}

// A log from an older version, or one with a torn end, is filled up by the start.
func TestAStartFillsUpALogWithoutPadding(t *testing.T) {
	for name, fsys := range map[string]FS{"copied": osFS{}, "in place": noCopyFS{}} {
		for _, c := range []struct {
			end       string
			cut, want int
		}{{"whole", 0, 4}, {"torn", 3, 3}} {
			t.Run(name+", "+c.end, func(t *testing.T) {
				path, _, _ := damagedLog(t, func([]byte) []byte { b := unpadded(); return b[:len(b)-c.cut] })
				for range 2 {
					if n := recovered(t, fsys, path); n != c.want {
						t.Fatalf("%d entries recovered, want %d", n, c.want)
					}
					if raw, err := os.ReadFile(path); err != nil || len(raw) != blockSize {
						t.Fatalf("the log has %d bytes (%v), want one block", len(raw), err)
					}
				}
			})
		}
	}
}

// fullFS has no room for a copy, and none for the padding either.
type fullFS struct{ noCopyFS }

type fullFile struct {
	File
	size int64
}

func (f fullFS) OpenFile(name string, flag int) (File, error) {
	file, err := f.noCopyFS.OpenFile(name, flag)
	if err != nil {
		return nil, err
	}
	size, err := file.Size()
	return &fullFile{file, size}, err
}

func (f *fullFile) Write(b []byte) (int, error) {
	at, err := f.Seek(0, io.SeekCurrent)
	if err != nil {
		return 0, err
	}
	if room := f.size - at; int64(len(b)) > room {
		n, _ := f.File.Write(b[:room])
		return n, errors.New("no room")
	}
	return f.File.Write(b)
}

func TestALogWithoutPaddingOnAFullDiskStillStarts(t *testing.T) {
	path, old, said := damagedLog(t, func([]byte) []byte { return unpadded() })
	s, err := OpenFS(fullFS{}, path)
	if err != nil {
		t.Fatal(err)
	}
	full := s.f.(timedFile).File.(*fullFile)
	full.size += 5 // room for a part of the padding
	if _, _, entries, err := s.Recover(); err != nil || len(entries) != 4 {
		t.Fatalf("%d entries, %v", len(entries), err)
	}
	if !strings.Contains(said.String(), "could not be filled up") {
		t.Errorf("no warning: %q", said)
	}
	if raw, err := os.ReadFile(path); err != nil || !bytes.Equal(raw, old) {
		t.Fatalf("the log changed (%v)", err)
	}
	// With room again, the next write goes behind the last entry and ends its block.
	full.size = 1 << 20
	if err := s.AppendEntries(raft.Entry{Term: 1, Index: 5}); err != nil {
		t.Fatal(err)
	}
	s.Close()
	if raw, err := os.ReadFile(path); err != nil || len(raw) != blockSize {
		t.Fatalf("the log has %d bytes (%v), want one block", len(raw), err)
	}
	if n := recovered(t, osFS{}, path); n != 5 {
		t.Fatalf("%d entries recovered, want 5", n)
	}
}
