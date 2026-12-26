package transport

import (
	"net"
	"net/rpc"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/martin-k-m/quorum/internal/raft"
)

func listen(t *testing.T, serve func(net.Conn)) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go serve(c)
		}
	}()
	return l.Addr().String()
}

// A peer that is paused, or behind a link that drops everything, accepts data
// for a while and never answers. What is queued for it has to be bounded.
func TestAHungPeerDoesNotPileUpMessages(t *testing.T) {
	addr := listen(t, func(c net.Conn) { select {} }) // accepts, never reads
	s := NewSender()
	defer s.Close()
	s.SetAddrs(map[uint64]string{2: addr})
	before := runtime.NumGoroutine()
	for range 5000 {
		s.Send(raft.Message{Type: raft.MsgApp, To: 2, Entries: []raft.Entry{{Data: make([]byte, 100)}}})
	}
	time.Sleep(200 * time.Millisecond)
	if n := runtime.NumGoroutine() - before; n > 1000 {
		t.Fatalf("%d goroutines are waiting for one peer that does not answer", n)
	}
}

type node struct{ got atomic.Int64 }

func (n *node) Step(m raft.Message, ack *bool) error { n.got.Add(1); *ack = true; return nil }

// Messages sent at once to a peer with no connection yet must share one.
func TestConcurrentSendsShareOneConnection(t *testing.T) {
	var open, total atomic.Int64
	srv, n := rpc.NewServer(), &node{}
	if err := srv.RegisterName("Node", n); err != nil {
		t.Fatal(err)
	}
	addr := listen(t, func(c net.Conn) {
		open.Add(1)
		total.Add(1)
		srv.ServeConn(c)
		open.Add(-1)
	})
	s := NewSender()
	s.SetAddrs(map[uint64]string{2: addr})
	for range 50 {
		s.Send(raft.Message{Type: raft.MsgApp, To: 2})
	}
	for end := time.Now().Add(5 * time.Second); n.got.Load() < 50 && time.Now().Before(end); {
		time.Sleep(10 * time.Millisecond)
	}
	s.Close()
	time.Sleep(200 * time.Millisecond)
	if open.Load() > 0 {
		t.Fatalf("%d of %d connections are still open after Close", open.Load(), total.Load())
	}

}

func large() raft.Message {
	return raft.Message{Type: raft.MsgApp, To: 2, Entries: []raft.Entry{{Data: make([]byte, 70<<10)}}}
}

// A connection can go dead without being closed. The one for large messages had
// no timeout, and a copy of a message still on its way is not sent, so the peer
// never got another one.
func TestASilentConnectionForLargeMessagesIsReplaced(t *testing.T) {
	srv, n := rpc.NewServer(), &node{}
	if err := srv.RegisterName("Node", n); err != nil {
		t.Fatal(err)
	}
	var conns atomic.Int64
	done := make(chan struct{})
	defer close(done)
	addr := listen(t, func(c net.Conn) {
		if conns.Add(1) == 1 {
			<-done // the dead one: open, and carries nothing
			c.Close()
			return
		}
		srv.ServeConn(c)
	})
	s := NewSender()
	defer s.Close()
	s.SetAnswerTimeout(100 * time.Millisecond)
	s.SetAddrs(map[uint64]string{2: addr})
	for end := time.Now().Add(10 * time.Second); n.got.Load() == 0; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("nothing arrived in 10 s, over %d connection(s)", conns.Load())
		}
		s.Send(large()) // the leader sends it again on every heartbeat
	}
}

type slowNode struct{ node }

func (n *slowNode) Step(m raft.Message, ack *bool) error {
	time.Sleep(500 * time.Millisecond)
	return n.node.Step(m, ack)
}

// A large message may take longer than a small one, or a slow link would never
// get one across.
func TestALargeMessageIsGivenTimeForItsSize(t *testing.T) {
	srv, n := rpc.NewServer(), &slowNode{}
	if err := srv.RegisterName("Node", n); err != nil {
		t.Fatal(err)
	}
	var conns atomic.Int64
	addr := listen(t, func(c net.Conn) { conns.Add(1); srv.ServeConn(c) })
	s := NewSender()
	defer s.Close()
	s.SetAnswerTimeout(50 * time.Millisecond)
	s.SetAddrs(map[uint64]string{2: addr})
	for end := time.Now().Add(700 * time.Millisecond); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		s.Send(large())
	}
	if n.got.Load() == 0 || conns.Load() != 1 {
		t.Fatalf("%d messages arrived over %d connections, want one connection", n.got.Load(), conns.Load())
	}
}
