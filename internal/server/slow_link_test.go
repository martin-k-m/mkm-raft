package server

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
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
	if behind.srv.node.Committed() < want || last != first {
		t.Fatalf("the follower never got its snapshot or kept deposing leaders: %d elections", last-first)
	}
}

// slowLink is one network cable: it carries rate bytes per second for all
// connections together, and each byte arrives delay later. Nobody answers at the
// other end until up is set.
type slowLink struct {
	addr  string
	rate  int
	delay time.Duration
	up    atomic.Bool
	bytes atomic.Int64
	wire  sync.Mutex
	free  time.Time // when the wire has carried all it was given; guarded by wire

	mu    sync.Mutex
	conns []net.Conn
}

// unplug closes every connection and accepts none until up is set again.
func (s *slowLink) unplug() {
	s.up.Store(false)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conns {
		c.Close()
	}
	s.conns = nil
}

func newSlowLink(t *testing.T, to string, rate int, delay time.Duration) *slowLink {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	s := &slowLink{addr: l.Addr().String(), rate: rate, delay: delay}
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			if !s.up.Load() {
				in.Close()
				continue
			}
			s.mu.Lock()
			s.conns = append(s.conns, in)
			s.mu.Unlock()
			go s.carry(in, to)
		}
	}()
	return s
}

// lateness is how far behind its rate the link may be and still make it up.
const lateness = 100 * time.Millisecond

// book gives the wire n more bytes and returns when it has carried them. A sleep
// ends late, by 15 ms and more on a busy machine, and there are hundreds in one
// snapshot. The next bytes are due from when the last were, not from when the sleep
// ended, or the delays add up and the link carries a fraction of its rate.
func (s *slowLink) book(now time.Time, n int) time.Time {
	if earliest := now.Add(-lateness); s.free.Before(earliest) {
		s.free = earliest
	}
	s.free = s.free.Add(time.Duration(n) * time.Second / time.Duration(s.rate))
	return s.free
}

// The link has to keep its rate when every sleep ends late.
func TestSlowLinkKeepsItsRate(t *testing.T) {
	const late = 15 * time.Millisecond
	s := &slowLink{rate: 2 << 20}
	start := time.Unix(1000, 0)
	now := start
	for range 512 { // 4 MB
		if due := s.book(now, 8<<10); due.After(now) {
			now = due.Add(late)
		}
	}
	if took := now.Sub(start); took < 1800*time.Millisecond || took > 2100*time.Millisecond {
		t.Fatalf("4 MB took %v at 2 MB/s", took)
	}
}

func (s *slowLink) carry(in net.Conn, to string) {
	defer in.Close()
	out, err := net.Dial("tcp", to)
	if err != nil {
		return
	}
	defer out.Close()
	go func() { io.Copy(in, out); in.Close() }()

	type chunk struct {
		b  []byte
		at time.Time
	}
	travelling := make(chan chunk, 1024)
	defer close(travelling)
	go func() {
		for c := range travelling {
			time.Sleep(time.Until(c.at))
			if _, err := out.Write(c.b); err != nil {
				in.Close()
			}
		}
	}()
	for {
		b := make([]byte, 8<<10)
		n, err := in.Read(b)
		if err != nil {
			return
		}
		s.wire.Lock()
		time.Sleep(time.Until(s.book(time.Now(), n)))
		s.wire.Unlock()
		s.bytes.Add(int64(n))
		travelling <- chunk{b[:n], time.Now().Add(s.delay)}
	}
}

// The same as TestSlowSnapshotStillInstalls over real sockets: 4 MB of state, a
// link that needs about two seconds for it, and elections after 300 to 600 ms. That
// is as short as it can be: a vote takes several disk syncs, and with shorter
// timeouts a machine with a slow disk holds elections without any link at fault.
func TestSnapshotOverASlowLinkStillInstalls(t *testing.T) { catchUpOverASlowLink(t, 20990, 20) }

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
	cable := newSlowLink(t, real[3], 2<<20, 40*time.Millisecond)
	slow := map[uint64]string{1: real[1], 2: real[2], 3: cable.addr}
	dirs := map[uint64]string{1: t.TempDir(), 2: t.TempDir(), 3: t.TempDir()}
	start := func(id uint64, addrs map[uint64]string) *Server {
		srv, err := New(Config{
			ID: id, Peers: ids, Addrs: addrs, DataDir: dirs[id],
			ElectionTick: 10, HeartbeatTick: 2, TickInterval: 30 * time.Millisecond, SnapshotThreshold: threshold,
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

	// The third node gets a few entries and then stops, so that it holds a part of
	// the log when it comes back.
	third := start(3, real)
	cable.up.Store(true)
	for range 8 {
		putThroughLeader(t, []*Server{two[0], two[1], third}, fsm.EncodePut([]byte("early"), []byte("v")), 10*time.Second)
	}
	awaitStatus(t, third, 10*time.Second, func(s Status) bool { return s.Applied >= 8 }, "the first entries")
	third.Stop()
	cable.unplug()
	for i := range 16 {
		putThroughLeader(t, two, fsm.EncodePut([]byte{byte(i)}, bytes.Repeat([]byte{1}, 256<<10)), 10*time.Second)
	}
	// A leader elected now does not know what the third node holds. It has to ask,
	// and every write asks again before the first answer is back.
	var next *Server
	if _, err := askLeader(two, 5*time.Second, func(s *Server) error {
		next = two[0]
		if next == s {
			next = two[1]
		}
		_, err := s.TransferLeadership(next.cfg.ID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(5 * time.Second); next.Status().Role != raft.Leader && time.Now().Before(end); {
		time.Sleep(time.Millisecond)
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
			case <-time.After(time.Millisecond):
				two[i%2].Propose(fsm.EncodePut([]byte("small"), []byte("v")))
			}
		}
	}()
	defer func() { close(stop); <-stopped }()

	cable.bytes.Store(0)
	third = start(3, real)
	cable.up.Store(true)
	began := time.Now()
	for end := time.Now().Add(20 * time.Second); third.Status().Applied < target && time.Now().Before(end); {
		time.Sleep(20 * time.Millisecond)
	}
	st := third.Status()
	elections := max(st.Term, two[0].Status().Term) - before
	megabytes := float64(cable.bytes.Load()) / (1 << 20)
	t.Logf("third node: snapshot %d, applied %d of %d after %v, %.1f MB sent, %d elections",
		st.SnapshotIndex, st.Applied, target, time.Since(began).Round(time.Millisecond), megabytes, elections)
	if st.Applied < target {
		t.Fatal("the third node never caught up")
	}
	// A slow machine may cause an election or two. The bugs caused over a hundred.
	if elections > 3 {
		t.Errorf("%d elections while it caught up", elections)
	}
	// It lacks 4 MB. Only the log is checked: there may be a newer snapshot by the
	// time one has arrived, and that is sent too.
	if threshold == 0 && megabytes > 9 {
		t.Errorf("%.1f MB were sent for 4 MB that it lacked", megabytes)
	}
}
