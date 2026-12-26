package main

import (
	"net"
	"strings"
	"testing"
	"time"

	"github.com/martin-k-m/quorum/internal/raft"
	"github.com/martin-k-m/quorum/internal/server"
)

// A follower rejects a get with Err set and the leader in LeaderHint. The CLI
// used to print only Err, so the hint the README promises was dropped and the
// user had to guess which node to retry against.
func TestGetErrorNamesTheLeaderOnRejection(t *testing.T) {
	cases := []struct {
		name  string
		reply getReply
		want  string
	}{
		{"follower with a known leader",
			getReply{Err: "server: not currently the leader", LeaderHint: 3},
			"get rejected: server: not currently the leader; current leader is node 3"},
		{"follower with no known leader",
			getReply{Err: "server: not currently the leader", LeaderHint: raft.None},
			"get rejected: server: not currently the leader"},
		{"key not found",
			getReply{Found: false},
			"key not found"},
		{"found",
			getReply{Found: true, Value: []byte("v")},
			""},
	}
	for _, c := range cases {
		got := ""
		if err := getError(c.reply); err != nil {
			got = err.Error()
		}
		if got != c.want {
			t.Errorf("%s: got %q, want %q", c.name, got, c.want)
		}
	}
}

// A value with a space in it and no quotes reaches the command as two arguments.
// The rest used to be dropped: `put -key hello world` stored an empty value and
// `put -key h -value hello big world` stored "hello", and both printed ok.
func TestLeftoverArgumentsAreRejected(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() { // answers nothing
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
	node := "-addr=" + l.Addr().String()
	for name, run := range map[string]func() error{
		"serve":    func() error { return runServe([]string{"-id=1", "extra"}) },
		"put":      func() error { return runPut([]string{node, "-key=h", "-value", "hello", "extra", "world"}) },
		"get":      func() error { return runGet([]string{node, "-key=h", "extra"}) },
		"delete":   func() error { return runDelete([]string{node, "-key=h", "extra"}) },
		"members":  func() error { return runMembers([]string{node, "-voters", "1,", "extra"}) },
		"transfer": func() error { return runTransfer([]string{node, "-to=2", "extra"}) },
	} {
		if err := run(); err == nil || !strings.Contains(err.Error(), `unexpected argument "extra"`) {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func TestPutNeedsAValue(t *testing.T) {
	srv, err := server.New(server.Config{
		ID: 1, Peers: []uint64{1}, Addrs: map[uint64]string{1: "127.0.0.1:0"}, DataDir: t.TempDir(),
		ElectionTick: 10, HeartbeatTick: 2, TickInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Stop)
	if err := srv.Serve(); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(10 * time.Second); srv.Status().Role != raft.Leader; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("no leader")
		}
	}

	if err := runPut([]string{"-addr", srv.Addr(), "-key=k"}); err == nil {
		t.Error("a put without -value was accepted")
	}
	if _, found, _, err := srv.Get([]byte("k")); err != nil || found {
		t.Errorf("after the refused put: found=%v err=%v", found, err)
	}
	if err := runPut([]string{"-addr", srv.Addr(), "-key=k", "-value", ""}); err != nil {
		t.Errorf("an explicit empty value: %v", err)
	}
	if v, found, _, err := srv.Get([]byte("k")); err != nil || !found || len(v) != 0 {
		t.Errorf("after an empty put: %q found=%v err=%v", v, found, err)
	}
}
