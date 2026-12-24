package server

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/martin-k-m/quorum/internal/fsm"
	"github.com/martin-k-m/quorum/internal/raft"
)

// A snapshot that takes longer than an election timeout to arrive. The leader used
// to send that follower nothing else, so it started an election every time, and
// the snapshot then arrived with an old term and was refused, for ever.
func TestSlowSnapshotStillInstalls(t *testing.T) {
	w, behind := divergedFollower(t)
	w.steps(5)
	for _, n := range w.up() {
		n.srv.send = func(m raft.Message) {
			if m.Type == raft.MsgSnap && w.side[m.From] == w.side[m.To] {
				w.net = append(w.net, simFlight{at: w.tick + 4*simElectionTick, m: m})
				return
			}
			w.send(m)
		}
	}
	clear(w.side)
	first, want := w.leader().srv.node.Term(), w.leader().srv.node.SnapshotIndex()
	for i := 0; i < 5000 && behind.srv.node.Committed() < want; i++ {
		w.steps(1)
	}
	last := uint64(0)
	for _, n := range w.up() {
		last = max(last, n.srv.node.Term())
	}
	t.Logf("tick %d: committed %d of %d, %d elections", w.tick, behind.srv.node.Committed(), want, last-first)
	if behind.srv.node.Committed() < want || last-first > 3 {
		t.Fatalf("the follower never got its snapshot or kept deposing leaders: %d elections", last-first)
	}
}

// slowLink forwards connections to addr at rate bytes per second for all of them
// together, as one network cable would.
func slowLink(t *testing.T, addr string, rate int) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	var wire sync.Mutex
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer in.Close()
				out, err := net.Dial("tcp", addr)
				if err != nil {
					return
				}
				defer out.Close()
				go func() { io.Copy(in, out); in.Close() }()
				b := make([]byte, 8<<10)
				for {
					n, err := in.Read(b)
					if n > 0 {
						wire.Lock()
						time.Sleep(time.Duration(n) * time.Second / time.Duration(rate))
						wire.Unlock()
						if _, err := out.Write(b[:n]); err != nil {
							return
						}
					}
					if err != nil {
						return
					}
				}
			}()
		}
	}()
	return l.Addr().String()
}

// The same as TestSlowSnapshotStillInstalls over real sockets: 4 MB of state, a
// link that needs about two seconds for it, and elections after 100 to 200 ms.
func TestSnapshotOverASlowLinkStillInstalls(t *testing.T) { catchUpOverASlowLink(t, 20990, 5) }

// The same with compaction off, which is the default. The missing entries travel
// in one message, sent again on every heartbeat and every write, so the follower
// hears nothing for longer than an election timeout.
func TestLogOverASlowLinkStillArrives(t *testing.T) {
	catchUpOverASlowLink(t, 20980, 0)
}

func catchUpOverASlowLink(t *testing.T, base int, threshold uint64) {
	t.Helper()
	ids := []uint64{1, 2, 3}
	real := map[uint64]string{}
	for _, id := range ids {
		real[id] = fmt.Sprintf("127.0.0.1:%d", base+int(id))
	}
	slow := map[uint64]string{1: real[1], 2: real[2], 3: slowLink(t, real[3], 2<<20)}
	start := func(id uint64, addrs map[uint64]string) *Server {
		srv, err := New(Config{
			ID: id, Peers: ids, Addrs: addrs, DataDir: t.TempDir(),
			ElectionTick: 10, HeartbeatTick: 2, TickInterval: 10 * time.Millisecond, SnapshotThreshold: threshold,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := srv.Serve(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(srv.Stop)
		return srv
	}
	two := []*Server{start(1, slow), start(2, slow)}
	for i := range 16 {
		putThroughLeader(t, two, fsm.EncodePut([]byte{byte(i)}, bytes.Repeat([]byte{1}, 256<<10)), 10*time.Second)
	}
	before := awaitLeader(t, two, 5*time.Second).Status().Term

	target := awaitLeader(t, two, 5*time.Second).Status().Committed

	// Clients keep writing meanwhile, and every write used to send it all again.
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
				two[i%2].Propose(fsm.EncodePut([]byte("small"), []byte("v")))
			}
		}
	}()
	defer func() { close(stop); <-stopped }()

	third := start(3, real)
	for end := time.Now().Add(20 * time.Second); third.Status().Applied < target && time.Now().Before(end); {
		time.Sleep(20 * time.Millisecond)
	}
	st := third.Status()
	t.Logf("third node: snapshot %d, applied %d of %d, and %d elections", st.SnapshotIndex, st.Applied, target, max(st.Term, two[0].Status().Term)-before)
	if st.Applied < target {
		t.Fatal("the third node never caught up")
	}
}
