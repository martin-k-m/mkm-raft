package storage

import (
	"bufio"
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/martin-k-m/quorum/internal/raft"
)

// A second `quorum serve` on the same -data used to recover the log before it
// found the port taken. If the live node was half way through an append, that cut
// the append off, and the live node then acknowledged it.
func TestSecondOpenLeavesALiveLogAlone(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node-1.log")
	live, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer live.Close()
	if _, _, _, err := live.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := live.AppendEntries(raft.Entry{Term: 1, Index: 1, Data: []byte("a")}); err != nil {
		t.Fatal(err)
	}
	second := encodeEntry(raft.Entry{Term: 1, Index: 2, Data: []byte("b")})
	if _, err := live.f.Write(second[:len(second)/2]); err != nil { // half an append
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if other, err := Open(path); err == nil {
		other.Recover()
		other.Close()
		t.Error("a log that is in use was opened again")
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Errorf("the live log went from %d to %d bytes", len(before), len(after))
	}

	live.Close()
	again, err := Open(path)
	if err != nil {
		t.Fatalf("open after a clean close: %v", err)
	}
	again.Close()
}

// The lock must not outlive the process that took it, or a node could not
// restart after a crash.
func TestAKilledProcessLeavesNoLock(t *testing.T) {
	if path := os.Getenv("QUORUM_TEST_HOLD"); path != "" {
		s, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		os.Stdout.WriteString("held\n")
		time.Sleep(time.Minute) // killed long before this ends
		s.Close()
		return
	}

	path := filepath.Join(t.TempDir(), "node-1.log")
	child := exec.Command(os.Args[0], "-test.run=^TestAKilledProcessLeavesNoLock$")
	child.Env = append(os.Environ(), "QUORUM_TEST_HOLD="+path)
	out, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(out).ReadString('\n')
	if line != "held\n" {
		t.Errorf("child said %q, %v", line, err)
	}
	if s, err := Open(path); err == nil {
		s.Close()
		t.Error("opened a log that another process holds")
	}
	child.Process.Kill()
	child.Wait()
	s, err := Open(path)
	if err != nil {
		t.Fatalf("open after the holder was killed: %v", err)
	}
	s.Close()
}
