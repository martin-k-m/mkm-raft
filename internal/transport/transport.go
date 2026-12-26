// Package transport turns raft.Message values into net/rpc calls between
// quorum nodes and back (design doc §5). It is deliberately the only place
// that knows an address exists: the raft package never sees a socket, and
// the server package only hands this a Message and a peer id.
//
// net/rpc over gob was chosen over gRPC for the reason recorded as an open
// question in docs/DESIGN.md §9: raft.Message and raft.Entry already have
// exported fields and no interfaces or channels in them, so they are directly
// gob-encodable — no .proto, no generated code, no extra dependency, which
// keeps the portfolio's dependency-light character intact.
package transport

import (
	"math/rand"
	"net"
	"net/rpc"
	"sync"
	"time"

	"github.com/martin-k-m/quorum/internal/raft"
)

// Sender delivers outbound raft messages to peers by dialing their net/rpc
// address, lazily and with connection reuse. Raft is designed to tolerate
// message loss — a dropped AppendEntries is just retried on the next
// heartbeat or Tick — so Send never blocks its caller on the network and
// never returns an error: a failed dial or call simply drops the message and
// discards the (presumably dead) cached connection so the next Send redials.
//
// Sender also doubles as this node's half of fault injection (milestone M5):
// Block/Unblock model a cut link, and DropRate models a lossy one, both
// applied on top of the real TCP path rather than a simulated one. This is
// the deliberate difference from internal/testsim, which drives raft.Node
// directly with no network at all: testsim proves the protocol is correct in
// principle, and these same fault primitives applied here prove the actual
// wire path — dialing, gob encoding, net/rpc, real goroutines and real
// sockets — survives the same faults in practice.
type Sender struct {
	mu      sync.Mutex
	addrs   map[uint64]string // peer id -> "host:port", set once via SetAddrs
	links   map[linkKey]*link
	closed  bool
	blocked map[uint64]bool

	// dropRate, set via SetDropRate, is the probability (checked once per
	// Send, independent of Block) that an otherwise-deliverable message is
	// silently dropped — a lossy-but-not-partitioned link. Unexported so
	// every access goes through the mutex; the drop itself is unseeded — this
	// is a real fault-injection tool for exercising the wire path, not a
	// reproducible one like internal/testsim.
	dropRate float64

	answerTimeout time.Duration
}

// linkKey: large messages get a connection of their own, because they would
// otherwise hold up every heartbeat behind them.
type linkKey struct {
	to   uint64
	bulk bool
}

// cargo is what a large message carries. The leader sends one again on every
// heartbeat until it is acknowledged, and a copy of one still on its way is of no
// use. Snapshots are all alike here: a newer one can wait.
type cargo struct {
	kind        raft.MsgType
	term, start uint64
}

type link struct {
	dialing sync.Mutex  // held while connecting, so that concurrent sends share one connection
	c       *rpc.Client // guarded by Sender.mu, as is unanswered
	// unanswered counts the messages sent and not yet acknowledged. A peer that
	// is paused or cut off answers none of them, and each holds its entries.
	unanswered int
	onItsWay   map[cargo]bool // large messages among them
	bytes      int            // and how much data all of them carry
}

const (
	maxUnanswered = 256
	dialTimeout   = 5 * time.Second
	// answerTimeout is for a connection that has gone silent. A peer answers as
	// soon as the message is queued there. A large message may take long just to
	// send, so it gets as much longer as the data on its connection needs at
	// slowestLink bytes per second.
	answerTimeout = 10 * time.Second
	slowestLink   = 64 << 10
)

// NewSender builds a Sender with no known addresses; call SetAddrs before
// the first Send, or messages to unknown peers are silently dropped (the
// same fate as a dial failure — Raft's retry behavior covers it).
func NewSender() *Sender {
	return &Sender{addrs: map[uint64]string{}, links: map[linkKey]*link{}, blocked: map[uint64]bool{}, answerTimeout: answerTimeout}
}

// SetAddrs replaces the full peer id -> address table.
func (s *Sender) SetAddrs(addrs map[uint64]string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.addrs = addrs
}

// SetDropRate changes the probability that a future Send silently drops a
// message; see the dropRate field doc. Safe to call while Send is being
// called concurrently.
func (s *Sender) SetDropRate(rate float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropRate = rate
}

// SetAnswerTimeout replaces the default of answerTimeout for future sends. Tests
// use it to see a silent connection given up without waiting that long.
func (s *Sender) SetAnswerTimeout(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.answerTimeout = d
}

// Block makes every future Send to id a no-op — as if the wire to that peer
// were cut — and drops any cached connection so nothing already dialed keeps
// working either. Combined with the peer's own Sender also blocking this
// node, it models a genuine two-way network partition; blocking only one
// side models a one-way link failure, which Raft must also tolerate.
func (s *Sender) Block(id uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blocked[id] = true
	s.hangUp(id)
}

// hangUp closes the connections to id. The caller holds s.mu.
func (s *Sender) hangUp(id uint64) {
	for _, bulk := range []bool{false, true} {
		if l := s.links[linkKey{id, bulk}]; l != nil && l.c != nil {
			l.c.Close()
			l.c = nil
		}
	}
}

// Unblock restores a previously blocked link.
func (s *Sender) Unblock(id uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.blocked, id)
}

// UnblockAll restores every previously blocked link — the general "heal"
// operation for a test that partitioned several peers at once.
func (s *Sender) UnblockAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blocked = map[uint64]bool{}
}

// Send delivers msg to msg.To asynchronously; the call returns immediately
// and does not wait for the peer to respond, matching Raft's own assumption
// that a sent message may be lost, delayed, or arrive after its retry. A message
// to a peer that already has too many unanswered is dropped.
func (s *Sender) Send(msg raft.Message) {
	key := linkKey{msg.To, msg.Bulk()}
	load := cargo{msg.Type, msg.Term, msg.LogIndex}

	s.mu.Lock()
	defer s.mu.Unlock()
	addr, known := s.addrs[msg.To]
	if !known || s.closed || s.blocked[msg.To] || (s.dropRate > 0 && rand.Float64() < s.dropRate) {
		return
	}
	l := s.links[key]
	if l == nil {
		l = &link{onItsWay: map[cargo]bool{}}
		s.links[key] = l
	}
	if l.unanswered >= maxUnanswered || key.bulk && l.onItsWay[load] {
		return
	}
	l.unanswered++
	l.bytes += msg.Size()
	if key.bulk {
		l.onItsWay[load] = true
	}
	go func() {
		s.deliver(l, addr, msg)
		s.mu.Lock()
		l.unanswered--
		l.bytes -= msg.Size()
		if key.bulk {
			delete(l.onItsWay, load)
		}
		s.mu.Unlock()
	}()
}

func (s *Sender) deliver(l *link, addr string, msg raft.Message) {
	c := s.connect(l, addr, msg.To)
	if c == nil {
		return
	}
	s.mu.Lock()
	limit := s.answerTimeout
	if msg.Bulk() {
		limit += time.Duration(l.bytes) * time.Second / slowestLink
	}
	s.mu.Unlock()
	silent := time.AfterFunc(limit, func() {
		if msg.Bulk() {
			c.Close() // the other connection may be fine
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if l.c == c {
			s.hangUp(msg.To)
		}
	})
	defer silent.Stop()
	var ack bool
	if err := c.Call("Node.Step", msg, &ack); err != nil {
		// Only this connection: another message may have replaced it already.
		s.mu.Lock()
		defer s.mu.Unlock()
		if l.c == c {
			l.c = nil
		}
		c.Close()
	}
}

// connect returns the link's connection, dialing if there is none, or nil.
func (s *Sender) connect(l *link, addr string, to uint64) *rpc.Client {
	l.dialing.Lock()
	defer l.dialing.Unlock()
	s.mu.Lock()
	c := l.c
	s.mu.Unlock()
	if c != nil {
		return c
	}
	conn, err := net.DialTimeout("tcp", addr, dialTimeout)
	if err != nil {
		return nil
	}
	c = rpc.NewClient(conn)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.blocked[to] {
		c.Close()
		return nil
	}
	l.c = c
	return c
}

// Close closes every connection. Later sends are dropped.
func (s *Sender) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	for _, l := range s.links {
		if l.c != nil {
			l.c.Close()
			l.c = nil
		}
	}
}
