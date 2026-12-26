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
	s, err := OpenFS(fsys, path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	_, _, entries, err := s.Recover()
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	return len(entries)
}

// One flipped byte in the second record used to drop the nine entries from there
// on without a word.
func TestWhatRecoveryCutsIsReportedAndKept(t *testing.T) {
	record := len(encodeEntry(raft.Entry{Term: 1, Index: 1, Data: []byte("value")}))
	for name, damage := range map[string]func([]byte) []byte{
		"flipped byte":   func(b []byte) []byte { b[record+12] ^= 1; return b },
		"flipped length": func(b []byte) []byte { b[record] ^= 0x80; return b },
	} {
		t.Run(name, func(t *testing.T) {
			path, raw, said := damagedLog(t, damage)
			if n := recovered(t, osFS{}, path); n != 1 {
				t.Fatalf("%d entries recovered, want 1", n)
			}
			if want := fmt.Sprintf("cut %d bytes", 9*record); !strings.Contains(said.String(), want) {
				t.Errorf("the log does not say %q: %q", want, said)
			}
			kept, _ := filepath.Glob(path + ".cut-*")
			if len(kept) != 1 {
				t.Fatalf("files with the cut bytes: %v", kept)
			}
			if got, err := os.ReadFile(kept[0]); err != nil || !bytes.Equal(got, raw[record:]) {
				t.Errorf("%s has %d bytes (%v), not the %d that were cut", kept[0], len(got), err, len(raw)-record)
			}

			// Nothing is wrong with the log now.
			said.Reset()
			if n := recovered(t, osFS{}, path); n != 1 || said.Len() > 0 {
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
	path, _, said := damagedLog(t, func(b []byte) []byte { return b[:len(b)-3] })
	if n := recovered(t, noRoomFS{}, path); n != 9 {
		t.Fatalf("%d entries recovered, want 9", n)
	}
	if !strings.Contains(said.String(), "no room") {
		t.Errorf("the log does not say that the bytes were not saved: %q", said)
	}
}
