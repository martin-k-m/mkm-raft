package server

import (
	"bytes"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/martin-k-m/quorum/internal/fsm"
)

// One TCP connection goes dead without being closed, as when a NAT or firewall
// forgets it. It is the one that carries large messages to node 3, so heartbeats
// still arrive and nothing looks wrong. Node 3 used to stay behind for ever.
func TestAFollowerRecoversFromADeadLargeMessageConnection(t *testing.T) {
	ids := []uint64{1, 2, 3}
	real := map[uint64]string{1: "127.0.0.1:20971", 2: "127.0.0.1:20972", 3: "127.0.0.1:20973"}

	// A forwarder in front of node 3 that can stop carrying one connection.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	t.Cleanup(func() { close(done); l.Close() })
	type flow struct {
		n    atomic.Int64
		dead atomic.Bool
	}
	var mu sync.Mutex
	var flows []*flow
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", real[3])
			if err != nil {
				in.Close()
				continue
			}
			f := &flow{}
			mu.Lock()
			flows = append(flows, f)
			mu.Unlock()
			pipe := func(dst, src net.Conn) {
				defer dst.Close()
				defer src.Close()
				b := make([]byte, 4<<10)
				for {
					n, err := src.Read(b)
					if f.dead.Load() {
						<-done // stay open, carry nothing
						return
					}
					f.n.Add(int64(n))
					if _, werr := dst.Write(b[:n]); werr != nil || err != nil {
						return
					}
				}
			}
			go pipe(out, in)
			go pipe(in, out)
		}
	}()

	via := map[uint64]string{1: real[1], 2: real[2], 3: l.Addr().String()}
	var s []*Server
	for _, id := range ids {
		addrs := via
		if id == 3 {
			addrs = real
		}
		srv, err := New(Config{ID: id, Peers: ids, Addrs: addrs, DataDir: t.TempDir(),
			ElectionTick: 10, HeartbeatTick: 2, TickInterval: 50 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		srv.Sender().SetAnswerTimeout(time.Second)
		if err := srv.Serve(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(srv.Stop)
		s = append(s, srv)
	}
	two := s[:2]
	if awaitLeader(t, s, 5*time.Second) == s[2] {
		s[2].TransferLeadership(1)
		awaitLeader(t, two, 5*time.Second)
	}
	put := func(k string, v []byte) {
		putThroughLeader(t, two, fsm.EncodePut([]byte(k), v), 30*time.Second)
	}
	large := bytes.Repeat([]byte{1}, 128<<10)
	put("warm", large) // opens the connection for large messages
	warm := awaitLeader(t, two, 5*time.Second).Status().Committed
	awaitStatus(t, s[2], 10*time.Second, func(x Status) bool { return x.Applied >= warm }, "the first large write")

	killed := 0
	mu.Lock()
	for _, f := range flows {
		if f.n.Load() > 100<<10 {
			f.dead.Store(true)
			killed++
		}
	}
	mu.Unlock()
	if killed == 0 {
		t.Fatal("no connection carried a large message, so this tests nothing")
	}
	put("a", large)
	for i := range 5 {
		put(fmt.Sprint("small", i), []byte("v"))
	}
	target := awaitLeader(t, two, 5*time.Second).Status().Committed
	start := time.Now()
	awaitStatus(t, s[2], 20*time.Second, func(x Status) bool { return x.Applied >= target }, "the end of the log")
	t.Logf("node 3 caught up after %v", time.Since(start).Round(time.Millisecond))
}
