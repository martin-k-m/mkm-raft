package server

// A deterministic crash simulator for the whole node: the real Server code, its
// real storage code and the real Raft core, run on a simulated clock, network
// and disk, all driven by one seed in one goroutine. A failing seed fails the
// same way every time.
//
// See EXPLAIN.md for how it works and what each check means.

import (
	"bytes"
	"flag"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"math/rand"
	"os"
	"runtime"
	"runtime/debug"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/martin-k-m/quorum/internal/checker"
	"github.com/martin-k-m/quorum/internal/fsm"
	"github.com/martin-k-m/quorum/internal/raft"
)

var (
	simSeeds    = flag.Int("quorum.sim.seeds", 300, "schedules the crash simulator runs")
	simSeedBase = flag.Int64("quorum.sim.seedbase", 1, "first seed of the crash simulator")
)

const (
	simElectionTick  = 10
	simHeartbeatTick = 2
	simFaultTicks    = 700 // ticks with faults on
	simHealTicks     = 1500
	simClients       = 3
	simOps           = 48 // client operations recorded per schedule, at most
	simKeys          = 4
)

type simNode struct {
	id      uint64
	disk    *simDisk
	srv     *Server // nil while the node is down
	pending map[uint64]pendingEntry
	boots   int
	upAt    int // tick to restart at, while down
	checked uint64
	kept    uint64 // highest index this node ever knew was committed
	booted  uint64 // where its log ended when it last started
	reread  bool   // checkReread has run since then
}

type simFlight struct {
	at int
	m  raft.Message
}

type simCall struct {
	node     uint64
	boot     int
	op       checker.Op
	prop     chan proposeResult
	read     chan getResult
	deadline int
	gaveUp   bool
	done     bool
	ok       bool // a read that returned a value, recorded in the history
}

// simAsk is a read on its way through a node.
type simAsk struct {
	node uint64
	boot int
	seen int // entries applied anywhere when the read was asked
	resp chan getResult
	out  chan getResult // nil for a background read
}

type appliedEntry struct {
	term  uint64
	kind  raft.EntryType
	data  []byte
	state []byte // the state machine's contents after applying it
}

type simStats struct {
	seeds, ops, inDoubt        int
	compactions, installs      int
	crashes, crashesInRecovery int
	crashesInInstall           int
	processCrashes             int
	membershipChanges          int
	learners, transfers        int
	wiped                      int
	cutDuring                  map[string]int
}

func (a *simStats) add(b simStats) {
	a.seeds += b.seeds
	a.ops += b.ops
	a.inDoubt += b.inDoubt
	a.compactions += b.compactions
	a.installs += b.installs
	a.crashes += b.crashes
	a.crashesInRecovery += b.crashesInRecovery
	a.crashesInInstall += b.crashesInInstall
	a.processCrashes += b.processCrashes
	a.membershipChanges += b.membershipChanges
	a.learners += b.learners
	a.transfers += b.transfers
	a.wiped += b.wiped
	if a.cutDuring == nil {
		a.cutDuring = map[string]int{}
	}
	for k, v := range b.cutDuring {
		a.cutDuring[k] += v
	}
}

// faultMix is how hostile one schedule is. Every seed draws its own, because a
// single fixed mix explores one kind of bad day very often and the others
// hardly ever: the rare bugs need a lot of one fault and little of the rest.
type faultMix struct {
	drop, duplicate, late float64 // chance a message is lost, sent twice, or held back
	lateness              int     // how long, in ticks, a held message may wait
	noise                 float64 // chance per tick of a background write
	partition, heal       float64 // chance per tick
	patience              int     // ticks a client waits before it gives up
	churn                 float64 // chance per tick of a membership change
	replay                float64 // chance per tick that an old message arrives again
	transfer              float64 // chance per tick of a leadership transfer
	processOnly           float64 // chance that a crash spares the machine
}

func drawMix(rng *rand.Rand) faultMix {
	return faultMix{
		drop:      0.15 * rng.Float64(),
		duplicate: 0.25 * rng.Float64(),
		late:      0.25 * rng.Float64(),
		lateness:  10 + rng.Intn(100),
		noise:     0.05 + 0.85*rng.Float64(),
		partition: 0.004 + 0.026*rng.Float64(),
		heal:      0.01 + 0.05*rng.Float64(),
		patience:  15 + rng.Intn(70),
		churn:     0.005 + 0.055*rng.Float64(),
		replay:    0.5 * rng.Float64(),
		transfer:  0.02 * rng.Float64(),

		processOnly: 0.6 * rng.Float64(),
	}
}

type sim struct {
	seed      int64
	rng       *rand.Rand
	mix       faultMix
	threshold uint64
	trailing  int      // Config.SnapshotTrailing
	ids       []uint64 // every machine
	voters    []uint64 // the bootstrap configuration
	nodes     map[uint64]*simNode
	net       []simFlight
	due       []simFlight    // this tick's deliveries, kept to reuse its memory
	old       []raft.Message // a few messages sent earlier, for replay
	side      map[uint64]int // partition group; all zero when healed
	tick      int
	clock     int64 // orders client calls and returns
	healing   bool

	diskErrors bool // disk operations also fail, not only stop
	maxMessage int  // Config.maxMessage
	wide       bool // seven machines, from one to six voting, and larger batches

	wipes        bool   // one node loses its disk at some point and restarts under its old id
	wiped        uint64 // a node a test gave an empty disk under its old id
	wipedStopped bool   // it found out and stopped

	badCommands bool // the test puts unreadable commands in the log on purpose

	calls   []*simCall
	asked   []simAsk
	history []checker.Op

	canon      []appliedEntry // canon[i] is the entry at log index i+1
	ref        *fsm.FSM
	leaderOf   map[uint64]uint64    // term -> the node that led it
	votedFor   map[[2]uint64]uint64 // {voter, term} -> candidate it told yes
	termShown  map[uint64]uint64    // highest term each node has put on the wire
	trace      uint64
	violations []string
	stats      simStats
}

func (w *sim) fail(format string, args ...any) {
	if len(w.violations) < 5 {
		w.violations = append(w.violations, fmt.Sprintf("tick %d: ", w.tick)+fmt.Sprintf(format, args...))
	}
}

func (w *sim) now() time.Time { w.clock++; return time.Unix(0, w.clock) }

func (w *sim) note(format string, args ...any) {
	h := fnv.New64a()
	fmt.Fprintf(h, "%d %d ", w.trace, w.tick)
	fmt.Fprintf(h, format, args...)
	w.trace = h.Sum64()
}

func newSim(seed int64) *sim { return newSimWith(seed, func(*sim) {}) }

func newSimWith(seed int64, setup func(*sim)) *sim {
	rng := rand.New(rand.NewSource(seed))
	w := &sim{
		seed: seed, rng: rng,
		nodes: map[uint64]*simNode{}, side: map[uint64]int{}, ref: fsm.New(),
		leaderOf: map[uint64]uint64{}, votedFor: map[[2]uint64]uint64{}, termShown: map[uint64]uint64{},
		stats: simStats{seeds: 1, cutDuring: map[string]int{}},
	}
	w.mix = drawMix(rng)
	w.threshold = uint64(2 + rng.Intn(9))
	w.trailing = []int{0, 1, -1, 3}[seed/16%4]
	switch seed % 3 {
	case 0:
		w.ids, w.voters = []uint64{1, 2, 3}, []uint64{1, 2, 3}
	case 1:
		w.ids, w.voters = []uint64{1, 2, 3, 4, 5}, []uint64{1, 2, 3, 4, 5}
	default: // five machines, three voting, and the voter set changes
		w.ids, w.voters = []uint64{1, 2, 3, 4, 5}, []uint64{1, 2, 3}
	}
	setup(w)
	if w.wide {
		w.ids = []uint64{1, 2, 3, 4, 5, 6, 7}
		w.voters = w.ids[:[]int{1, 2, 4, 6}[seed%4]]
	}
	for _, id := range w.ids {
		w.nodes[id] = &simNode{id: id, disk: w.newDisk()}
		w.start(w.nodes[id])
	}
	return w
}

// newDisk returns an empty disk. In half of the schedules a power cut also destroys
// a sector that was being written. Not together with disk errors: those can make a
// start write the log in place, where such a drive can take old entries (docs/BUGS.md §36).
func (w *sim) newDisk() *simDisk {
	d := newSimDisk(w.rng)
	d.ruinsSector = w.seed/4%2 == 1 && !w.diskErrors
	if w.seed/8%2 == 1 {
		d.sector = 4096
	}
	return d
}

func (w *sim) reconfigures() bool { return len(w.voters) < len(w.ids) }

// start boots a node from whatever its disk holds.
func (w *sim) start(n *simNode) {
	defer w.recoverCut(n, false, true)
	addrs := map[uint64]string{}
	for _, id := range w.ids {
		addrs[id] = "sim"
	}
	srv, err := New(Config{
		ID: n.id, Peers: w.voters, Addrs: addrs, DataDir: "/data",
		ElectionTick: simElectionTick, HeartbeatTick: simHeartbeatTick,
		SnapshotThreshold: w.threshold, SnapshotTrailing: w.trailing, fs: n.disk, maxMessage: w.maxMessage,
	})
	if err != nil && n.disk.failed {
		w.crash(n) // the disk said no; it may work next time
		return
	}
	if err != nil {
		w.fail("node %d could not restart from its own disk: %v", n.id, err)
		n.upAt = 1 << 30
		return
	}
	srv.send = w.send
	srv.onApply = func(e raft.Entry) { w.applied(n, e) }
	n.srv, n.pending, n.checked = srv, map[uint64]pendingEntry{}, 0
	n.booted, n.reread = srv.node.LastIndex(), false
	n.boots++
	// It had fsynced that entry and everything before it, and nothing may ever
	// remove a committed entry.
	if last := srv.node.LastIndex(); last < n.kept {
		w.fail("node %d restarted with its log ending at %d, having known index %d was committed", n.id, last, n.kept)
	}
	if term := srv.node.Term(); term < w.termShown[n.id] {
		w.fail("node %d restarted at term %d after telling others it was at term %d", n.id, term, w.termShown[n.id])
	}
	if to, ok := w.votedFor[[2]uint64{n.id, srv.node.Term()}]; ok && srv.node.VotedFor() != to {
		w.fail("node %d restarted without its vote for %d in term %d, and could vote again", n.id, to, srv.node.Term())
	}
	w.check(n)
}

// recoverCut turns a panic out of a node into a crash of that node.
func (w *sim) recoverCut(n *simNode, installing, recovering bool) {
	r := recover()
	if r == nil {
		return
	}
	if _, ok := r.(wrongDisk); ok && n.id == w.wiped {
		n.srv, n.pending, n.upAt = nil, nil, 1<<30
		w.wipedStopped = true
		return
	}
	if _, ok := r.(powerCut); !ok && !n.disk.failed {
		w.fail("node %d panicked: %v", n.id, r)
	}
	w.note("cut %d %s", n.id, n.disk.cutDuring)
	w.stats.cutDuring[n.disk.cutDuring]++
	if installing {
		w.stats.crashesInInstall++
	}
	if recovering {
		w.stats.crashesInRecovery++
	}
	w.crash(n)
}

// crash stops a node. Usually the whole machine loses power. In some of them
// only the process dies, and the node reads back writes that no fsync covers.
func (w *sim) crash(n *simNode) {
	n.srv, n.pending = nil, nil
	n.disk.failIn, n.disk.failed = -1, false
	if !w.healing && w.rng.Float64() < w.mix.processOnly {
		w.stats.processCrashes++
		n.disk.processDied()
	} else {
		w.stats.crashes++
		n.disk.reboot()
	}
	n.upAt = w.tick + 1 + w.rng.Intn(60)
}

// run delivers one event to a node, then finishes it the way the event loop
// does: apply, compact, answer.
func (w *sim) run(n *simNode, installing bool, event func(*Server)) {
	if n.srv == nil {
		return
	}
	defer w.recoverCut(n, installing, false)
	before := n.srv.node.SnapshotIndex()
	event(n.srv)
	w.checkReread(n)
	installed := n.srv.node.SnapshotIndex()
	if installing && installed > before {
		w.stats.installs++
	}
	n.srv.settle(n.pending)
	w.checkReads(n)
	if n.srv.node.SnapshotIndex() > installed {
		w.stats.compactions++
	}
	w.check(n)
}

// --- the network -------------------------------------------------------------

func (w *sim) send(m raft.Message) {
	// What a message promises has to survive the sender losing power.
	// Not a pre-vote or a yes to one, which name a term nobody is in yet.
	if m.Type != raft.MsgPreVote && (m.Type != raft.MsgPreVoteResp || m.Reject) {
		w.termShown[m.From] = max(w.termShown[m.From], m.Term)
	}
	if m.Type == raft.MsgVoteResp && !m.Reject {
		k := [2]uint64{m.From, m.Term}
		if prev, ok := w.votedFor[k]; ok && prev != m.To {
			w.fail("node %d voted for both %d and %d in term %d", m.From, prev, m.To, m.Term)
		}
		w.votedFor[k] = m.To
	}
	if m.Type == raft.MsgAppResp && !m.Reject {
		w.checkClaim(m)
	}
	if len(w.old) < 40 {
		w.old = append(w.old, m)
	} else if w.rng.Intn(20) == 0 {
		w.old[w.rng.Intn(len(w.old))] = m
	}
	if w.side[m.From] != w.side[m.To] {
		return
	}
	copies, delay := 1, 1
	if !w.healing {
		if w.rng.Float64() < w.mix.drop {
			return
		}
		if w.rng.Float64() < w.mix.duplicate {
			copies = 2
		}
	}
	for i := 0; i < copies; i++ {
		if !w.healing {
			delay = 1 + w.rng.Intn(3)
			if w.rng.Float64() < w.mix.late {
				delay = 1 + w.rng.Intn(w.mix.lateness) // long enough to arrive stale
			}
		}
		w.net = append(w.net, simFlight{at: w.tick + delay, m: m})
	}
}

// --- invariants --------------------------------------------------------------

// checkClaim looks at a follower saying "my log matches yours up to Match" at
// the moment it says it. The leader counts that toward committing, so it has to
// be true: the same term at that index, which by Raft's log matching property
// means the same entries all the way up to it.
//
// The checks on applied state and on client histories would also see a false
// claim, but only if the leader then failed in the few ticks before the
// follower was repaired.
func (w *sim) checkClaim(m raft.Message) {
	follower, leader := w.nodes[m.From].srv, w.nodes[m.To].srv
	if follower == nil || leader == nil || leader.node.Role() != raft.Leader || leader.node.Term() != m.Term {
		return
	}
	held, ok := termAt(follower.node, m.Match)
	if !ok {
		return // compacted here, so committed
	}
	want, ok := termAt(leader.node, m.Match)
	switch {
	case m.Match > leader.node.LastIndex():
		w.fail("false match: node %d claims index %d, past the end of leader %d's log at %d", m.From, m.Match, m.To, leader.node.LastIndex())
	case ok && held != want:
		w.fail("false match: node %d claims index %d where it holds term %d and leader %d holds term %d", m.From, m.Match, held, m.To, want)
	}
}

// termAt returns the term of the entry a node holds at index, if it still knows.
func termAt(n *raft.Node, index uint64) (uint64, bool) {
	log := n.Entries() // log[0] stands for the last entry discarded
	if index < log[0].Index || index > n.LastIndex() {
		return 0, false
	}
	return log[index-log[0].Index].Term, true
}

// applied checks state machine safety: the entry a node applies at an index is
// the entry every other node, in any term, applied there.
func (w *sim) applied(n *simNode, e raft.Entry) {
	i := int(e.Index)
	switch {
	case i == len(w.canon)+1:
		if e.Type == raft.EntryNormal {
			if err := w.ref.Apply(e.Data); err != nil && !w.badCommands {
				w.fail("unreadable command at index %d: %v", i, err)
			}
		}
		w.canon = append(w.canon, appliedEntry{term: e.Term, kind: e.Type, data: e.Data, state: w.ref.Snapshot()})
	case i <= len(w.canon):
		c := w.canon[i-1]
		if c.term != e.Term || c.kind != e.Type || !bytes.Equal(c.data, e.Data) {
			w.fail("state machine safety: node %d applied a term %d entry at index %d where a term %d entry was applied before",
				n.id, e.Term, i, c.term)
		}
	default:
		w.fail("node %d applied index %d before anyone applied %d", n.id, i, len(w.canon)+1)
	}
}

// checkReread looks at the first entries a node appends after a start: if it
// stopped now, it has to find them again. It would not if they followed a log that
// contradicts the snapshot, which the start should have thrown away. Waiting for
// that crash to happen is not enough: the next compaction rewrites the log, so it
// would have to come in the few entries before that.
func (w *sim) checkReread(n *simNode) {
	node := n.srv.node
	if n.reread || node.LastIndex() <= n.booted {
		return
	}
	n.reread = true
	cfg := n.srv.cfg
	cfg.fs = n.disk.copied()
	again, err := New(cfg)
	if err != nil {
		w.fail("node %d could not start again after its first append: %v", n.id, err)
		return
	}
	if got := again.node; got.LastIndex() != node.LastIndex() || got.Entries()[len(got.Entries())-1].Term != node.Entries()[len(node.Entries())-1].Term {
		w.fail("node %d appended up to index %d, and would restart with a log that ends at %d", n.id, node.LastIndex(), got.LastIndex())
	}
}

func (w *sim) check(n *simNode) {
	s := n.srv
	node := s.node
	n.kept = max(n.kept, node.Committed())

	if node.Role() == raft.Leader {
		if prev, ok := w.leaderOf[node.Term()]; ok && prev != n.id {
			w.fail("election safety: nodes %d and %d both led term %d", prev, n.id, node.Term())
		}
		w.leaderOf[node.Term()] = n.id
	}

	log := node.Entries() // log[0] stands for the last entry discarded
	for i := 1; i < len(log); i++ {
		if log[i].Index != log[i-1].Index+1 || log[i].Term < log[i-1].Term {
			w.fail("node %d holds a broken log: index %d term %d follows index %d term %d",
				n.id, log[i].Index, log[i].Term, log[i-1].Index, log[i-1].Term)
			break
		}
	}

	// What it has applied and still holds, it may send to a follower. That includes
	// entries below its snapshot, which nothing else here looks at.
	for _, e := range log[1:] {
		if e.Index > s.lastApplied || int(e.Index) > len(w.canon) {
			break
		}
		if c := w.canon[e.Index-1]; c.term != e.Term || c.kind != e.Type || !bytes.Equal(c.data, e.Data) {
			w.fail("node %d holds a term %d entry at index %d where a term %d entry was applied", n.id, e.Term, e.Index, c.term)
			break
		}
	}

	if s.lastApplied != n.checked {
		n.checked = s.lastApplied
		var want []byte
		switch {
		case s.lastApplied == 0:
			want = fsm.New().Snapshot()
		case int(s.lastApplied) <= len(w.canon):
			want = w.canon[s.lastApplied-1].state
		}
		if want == nil || !bytes.Equal(s.fsm.Snapshot(), want) {
			w.fail("node %d says it applied index %d but its state is not the state at that index", n.id, s.lastApplied)
		}
	}

	for idx := range n.pending {
		if idx <= s.lastApplied {
			w.fail("node %d applied past index %d and never answered the request waiting there", n.id, idx)
			delete(n.pending, idx)
		}
	}
}

func (w *sim) ask(n *simNode, key string, out chan getResult) {
	resp := make(chan getResult, 1)
	w.asked = append(w.asked, simAsk{n.id, n.boots, len(w.canon), resp, out})
	w.run(n, false, func(s *Server) { s.read([]getReq{{key: []byte(key), resp: resp}}) })
}

// checkReads looks at each read the moment it is answered: the node must have
// applied every entry that any node had applied when the read was asked. The
// check on client histories sees a stale read only if one of the few recorded
// clients wrote that key in between.
func (w *sim) checkReads(n *simNode) {
	kept := w.asked[:0]
	for _, a := range w.asked {
		if at := w.nodes[a.node]; at.srv == nil || at.boots != a.boot {
			continue // its node went down, and the answer with it
		}
		if a.node != n.id || len(a.resp) == 0 {
			kept = append(kept, a)
			continue
		}
		r := <-a.resp
		if r.err == nil && int(n.srv.lastApplied) < a.seen {
			w.fail("stale read: node %d answered at index %d a read asked when index %d was applied", n.id, n.srv.lastApplied, a.seen)
		}
		if a.out != nil {
			a.out <- r
		}
	}
	w.asked = kept
}

// --- clients -----------------------------------------------------------------

func (w *sim) up() []*simNode {
	var out []*simNode
	for _, id := range w.ids {
		if w.nodes[id].srv != nil {
			out = append(out, w.nodes[id])
		}
	}
	return out
}

// target is mostly a node that believes it leads, which after a partition may
// be the wrong one.
func (w *sim) target() *simNode {
	up := w.up()
	if len(up) == 0 {
		return nil
	}
	var leaders []*simNode
	for _, n := range up {
		if n.srv.node.Role() == raft.Leader {
			leaders = append(leaders, n)
		}
	}
	if len(leaders) > 0 && w.rng.Float64() < 0.85 {
		return leaders[w.rng.Intn(len(leaders))]
	}
	return up[w.rng.Intn(len(up))]
}

func (w *sim) submit(n *simNode, client int, op checker.Op) *simCall {
	c := &simCall{node: n.id, boot: n.boots, op: op, deadline: w.tick + w.mix.patience}
	c.op.Client, c.op.Call = client, w.now()
	w.calls = append(w.calls, c)
	if op.Type == checker.OpGet {
		c.read = make(chan getResult, 1)
		w.ask(n, op.Key, c.read)
		return c
	}
	data := fsm.EncodePut([]byte(op.Key), op.Value)
	if op.Type == checker.OpDelete {
		data = fsm.EncodeDelete([]byte(op.Key))
	}
	c.prop = make(chan proposeResult, 1)
	w.run(n, false, func(s *Server) { s.propose([]proposeReq{{data: data, resp: c.prop}}, n.pending) })
	return c
}

// poll records every answer that has arrived.
func (w *sim) poll() {
	for _, c := range w.calls {
		if c.done {
			continue
		}
		select {
		case r := <-c.prop:
			c.done = true
			switch {
			case r.applied:
				w.record(c, false)
			case r.err != nil && !c.gaveUp:
				w.record(c, true)
			}
		case r := <-c.read:
			c.done = true
			if r.err == nil && !c.gaveUp {
				c.op.ResultFound, c.op.ResultValue = r.found, r.value
				c.ok = true
				w.record(c, false)
			}
		default:
			down := w.nodes[c.node].srv == nil || w.nodes[c.node].boots != c.boot
			if !c.gaveUp && (down || w.tick > c.deadline) {
				c.gaveUp = true
				if c.op.Type != checker.OpGet {
					w.record(c, true) // it may yet commit
				}
			}
		}
	}
}

// record adds a call to the history. A write already recorded as in doubt that
// then succeeds stays in doubt, which only makes the check more lenient.
func (w *sim) record(c *simCall, inDoubt bool) {
	if c.gaveUp && !inDoubt {
		return
	}
	c.op.InDoubt = inDoubt
	c.op.Return = w.now()
	w.history = append(w.history, c.op)
}

func (w *sim) clientsStep(busy []*simCall) {
	for i := range busy {
		if c := busy[i]; c != nil && !c.done && !c.gaveUp {
			continue
		}
		if len(w.calls) >= 140 || len(w.history) >= simOps-simClients || w.rng.Float64() > 0.12 {
			continue
		}
		n := w.target()
		if n == nil {
			continue
		}
		op := checker.Op{Key: fmt.Sprintf("k%d", w.rng.Intn(simKeys))}
		switch r := w.rng.Float64(); {
		case r < 0.55:
			op.Type, op.Value = checker.OpPut, []byte(fmt.Sprintf("v%d", w.clock))
		case r < 0.65:
			op.Type = checker.OpDelete
		default:
			op.Type = checker.OpGet
		}
		busy[i] = w.submit(n, i, op)
	}
}

// --- faults ------------------------------------------------------------------

func (w *sim) faults() {
	switch r := w.rng.Float64(); {
	case r < w.mix.partition: // partition: a random minority, often the leader alone
		clear(w.side)
		cut := w.ids[w.rng.Intn(len(w.ids))]
		if n := w.target(); n != nil && w.rng.Intn(2) == 0 {
			cut = n.id
		}
		w.side[cut] = 1
		if len(w.ids) >= 5 && w.rng.Intn(2) == 0 {
			w.side[w.ids[w.rng.Intn(len(w.ids))]] = 1
		}
		w.note("partition %v", w.side)
	case r < w.mix.partition+w.mix.heal:
		clear(w.side)
	}

	up := w.up()
	if len(up) == 0 {
		return
	}
	n := up[w.rng.Intn(len(up))]
	switch r := w.rng.Float64(); {
	case r < 0.006: // power cut between two events
		w.note("cut %d between events", n.id)
		n.disk.cutDuring = "between events"
		w.stats.cutDuring[n.disk.cutDuring]++
		w.crash(n)
	case r < 0.018: // power cut a few disk operations from now
		n.disk.fuse = w.rng.Intn(6)
	case r < 0.060: // power cut inside the next snapshot write or install
		n.disk.aim = w.rng.Intn(12)
	}

	if w.diskErrors && w.rng.Float64() < 0.03 {
		n.disk.failIn = w.rng.Intn(10)
	}

	if w.rng.Float64() < w.mix.transfer {
		if n := w.target(); n != nil && n.srv.node.Role() == raft.Leader {
			to := w.ids[w.rng.Intn(len(w.ids))]
			resp := make(chan transferResult, 1)
			w.run(n, false, func(s *Server) { s.transfer(transferReq{to: to, resp: resp}) })
			if n.srv != nil && n.srv.node.Transferee() == to {
				w.stats.transfers++
				w.note("transfer %d>%d", n.id, to)
			}
		}
	}

	if w.reconfigures() && w.rng.Float64() < w.mix.churn {
		if n := w.target(); n != nil && n.srv.node.Role() == raft.Leader && w.rng.Intn(4) == 0 {
			id := w.ids[w.rng.Intn(len(w.ids))]
			resp := make(chan confResult, 1)
			before := n.srv.node.LastIndex()
			w.run(n, false, func(s *Server) { s.addLearner(learnerReq{ids: []uint64{id}, resp: resp}, n.pending) })
			if n.srv != nil && n.srv.node.LastIndex() > before {
				w.stats.learners++
				w.note("learner %d", id)
			}
		} else if n != nil && n.srv.node.Role() == raft.Leader {
			perm := w.rng.Perm(len(w.ids))
			var next []uint64
			for _, i := range perm[:2+w.rng.Intn(4)] {
				next = append(next, w.ids[i])
			}
			resp := make(chan confResult, 1)
			before := n.srv.node.LastIndex()
			w.run(n, false, func(s *Server) { s.changeMembership(confReq{voters: next, resp: resp}, n.pending) })
			if n.srv != nil && n.srv.node.LastIndex() > before {
				w.stats.membershipChanges++
				w.note("change %v", next)
			}
		}
	}
}

// noise is background traffic: reads and writes nobody waits for and the history
// does not record. The writes fill logs quickly, so a partitioned leader builds up
// a long tail that will have to be thrown away, and a cut-off follower falls behind
// the leader's snapshot. State machine safety still covers every one of them.
func (w *sim) noise() {
	for _, n := range w.up() {
		if n.srv == nil || n.srv.node.Role() != raft.Leader {
			continue
		}
		if len(w.asked) < 20 && w.rng.Float64() < 0.2 {
			w.ask(n, "noise", nil)
		}
		if n.srv == nil || w.rng.Float64() > w.mix.noise {
			continue
		}
		resp := make(chan proposeResult, 1)
		data := fsm.EncodePut([]byte("noise"), []byte(fmt.Sprintf("%d", w.tick)))
		batch := []proposeReq{{data: data, resp: resp}}
		for w.wide && w.rng.Intn(2) == 0 {
			batch = append(batch, proposeReq{data: data, resp: make(chan proposeResult, 1)})
		}
		w.run(n, false, func(s *Server) { s.propose(batch, n.pending) })
	}
}

// --- the schedule ------------------------------------------------------------

func (w *sim) step() {
	w.tick++
	if !w.healing {
		w.faults()
	}
	for _, id := range w.ids {
		n := w.nodes[id]
		if n.srv == nil && w.tick >= n.upAt {
			if !w.healing && w.rng.Float64() < 0.15 {
				n.disk.fuse = w.rng.Intn(5) // power cut during recovery
			}
			if !w.healing && w.diskErrors && w.rng.Float64() < 0.25 {
				n.disk.failIn = w.rng.Intn(30)
			}
			w.start(n)
		}
		w.run(n, false, func(s *Server) { s.tick() })
	}
	if w.wipes && !w.healing && w.wiped == 0 && w.tick > 100 && w.rng.Intn(50) == 0 {
		w.wipeSomebody()
	}
	if !w.healing && len(w.old) > 0 && w.rng.Float64() < w.mix.replay {
		if m := w.old[w.rng.Intn(len(w.old))]; w.side[m.From] == w.side[m.To] {
			w.net = append(w.net, simFlight{at: w.tick, m: m})
		}
	}
	due, later := w.due[:0], w.net[:0]
	for _, f := range w.net {
		if f.at <= w.tick {
			due = append(due, f)
		} else {
			later = append(later, f)
		}
	}
	w.net, w.due = later, due
	w.rng.Shuffle(len(due), func(i, j int) { due[i], due[j] = due[j], due[i] })
	for _, f := range due {
		w.note("%d>%d %v t%d i%d m%d %v", f.m.From, f.m.To, f.m.Type, f.m.Term, f.m.LogIndex, f.m.Match, f.m.Reject)
		w.run(w.nodes[f.m.To], f.m.Type == raft.MsgSnap, func(s *Server) { s.deliver(f.m) })
	}
}

// settled returns the leader once every voter it knows of holds and has
// applied everything in its log.
func (w *sim) settled() *simNode {
	for _, n := range w.up() {
		s := n.srv
		cfg := s.node.Config()
		if s.node.Role() != raft.Leader || cfg.IsJoint() || s.lastApplied != s.node.LastIndex() {
			continue
		}
		all := true
		for _, id := range cfg.Voters {
			if id == w.wiped {
				continue // it is not supposed to catch up
			}
			v := w.nodes[id].srv
			all = all && v != nil && v.lastApplied == s.lastApplied
		}
		if all {
			return n
		}
	}
	return nil
}

// drain heals every fault and waits for the cluster to agree. It writes nothing
// itself. It used to push the log past every index a lost leader had used, which
// hid requests that are only answered when somebody else happens to write.
func (w *sim) drain() *simNode {
	w.healing = true
	clear(w.side)
	for _, n := range w.up() {
		n.disk.fuse, n.disk.aim, n.disk.failIn = -1, -1, -1
	}
	for _, id := range w.ids {
		if n := w.nodes[id]; n.srv == nil {
			n.disk.reboot()
			n.upAt = w.tick
		}
	}
	for i := 0; i < simHealTicks; i++ {
		w.step()
		w.poll()
		if n := w.settled(); n != nil {
			return n
		}
	}
	return nil
}

func (w *sim) runSchedule() {
	busy := make([]*simCall, simClients)
	for w.tick < simFaultTicks && len(w.violations) == 0 {
		w.step()
		w.poll()
		w.clientsStep(busy)
		w.noise()
	}
	if len(w.violations) > 0 {
		return
	}
	leader := w.drain()
	if leader == nil {
		var where []string
		for _, n := range w.up() {
			st := n.srv.Status()
			where = append(where, fmt.Sprintf("node %d %v term %d applied %d of %d %v", n.id, st.Role, st.Term, st.Applied, st.LastIndex, st.Config))
		}
		w.fail("the healed cluster did not converge: %s", strings.Join(where, "; "))
		return
	}

	// Requests still waiting get a budget to be answered, before the reads below
	// add entries that could answer them by accident.
	for i := 0; i < simHealTicks && w.stuck() != nil; i++ {
		w.step()
		w.poll()
	}
	if c := w.stuck(); c != nil {
		w.fail("a request to node %d, which stayed up, was never answered", c.node)
	}

	// Read every key back: a lost write shows up here.
	for k := 0; k < simKeys; k++ {
		if !w.finalRead(fmt.Sprintf("k%d", k)) {
			w.fail("no read of key k%d succeeded on a healed cluster", k)
		}
	}
	// A write still unanswered may have taken effect. Leaving it out of the
	// history would make a later read of its value look impossible.
	for _, c := range w.calls {
		if !c.done && !c.gaveUp && c.op.Type != checker.OpGet {
			w.record(c, true)
		}
	}
	for _, res := range checker.Check(w.history) {
		if !res.Linearizable {
			w.fail("not linearizable: key %q over %d operations", res.Key, res.OpCount)
		}
	}
}

// leader returns the node that leads the highest term, if any.
func (w *sim) leader() *simNode {
	var best *simNode
	for _, n := range w.up() {
		if n.srv.node.Role() == raft.Leader && (best == nil || n.srv.node.Term() > best.srv.node.Term()) {
			best = n
		}
	}
	return best
}

// finalRead asks the current leader for key until one read returns a value or
// says the key is absent. A leader can still change after the cluster settled,
// so an error or a slow answer means asking again.
func (w *sim) finalRead(key string) bool {
	for end := w.tick + simHealTicks; w.tick < end; {
		n := w.leader()
		if n == nil {
			w.step()
			w.poll()
			continue
		}
		c := w.submit(n, simClients+1, checker.Op{Key: key, Type: checker.OpGet})
		c.deadline = w.tick + 100
		for !c.done && !c.gaveUp {
			w.step()
			w.poll()
		}
		if c.ok {
			return true
		}
	}
	return false
}

// stuck returns a request that a node which never restarted has not answered.
// A removed node that was never told so may still be waiting; one that knows
// has no reason to.
func (w *sim) stuck() *simCall {
	l := w.leader()
	if l == nil {
		return nil
	}
	voters := l.srv.node.Config().Voters
	for _, c := range w.calls {
		n := w.nodes[c.node]
		if c.done || n.srv == nil || n.boots != c.boot {
			continue
		}
		node := n.srv.node
		cfg := node.Config()
		knowsItLeft := !node.ConfChangeInFlight() && !cfg.IsVoter(c.node) && !cfg.IsLearner(c.node)
		if slices.Contains(voters, c.node) || knowsItLeft {
			return c
		}
	}
	return nil
}

func runSim(seed int64) *sim { return runSimWith(seed, func(*sim) {}) }

func runSimWith(seed int64, setup func(*sim)) *sim {
	w := newSimWith(seed, setup)
	w.runSchedule()
	w.stats.ops = len(w.history)
	for _, op := range w.history {
		if op.InDoubt {
			w.stats.inDoubt++
		}
	}
	return w
}

// TestSimCrashSchedules is the main run. Raise -quorum.sim.seeds for more, and
// rerun one failure with -quorum.sim.seedbase=<seed> -quorum.sim.seeds=1.
func TestSimCrashSchedules(t *testing.T) { simSchedules(t, *simSeeds, func(*sim) {}) }

func simSchedules(t *testing.T, seedCount int, setup func(*sim)) simStats {
	t.Helper()
	type failure struct {
		seed      int64
		threshold uint64
		machines  int
		report    []string
	}
	var (
		mu       sync.Mutex
		total    simStats
		failures []failure
		wg       sync.WaitGroup
	)
	// Schedules allocate a lot and keep almost nothing, so collect less often.
	defer debug.SetGCPercent(debug.SetGCPercent(400))
	// Recovery reports every torn record, and here there are a great many.
	log.SetOutput(io.Discard)
	defer log.SetOutput(os.Stderr)

	// Only the result of each schedule is kept: a long run would not fit in
	// memory otherwise.
	seeds := make(chan int64)
	for range min(runtime.GOMAXPROCS(0), 6) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seed := range seeds {
				w := runSimWith(seed, setup)
				mu.Lock()
				total.add(w.stats)
				if len(w.violations) > 0 {
					failures = append(failures, failure{seed, w.threshold, len(w.ids), w.violations})
				}
				mu.Unlock()
			}
		}()
	}
	for i := range seedCount {
		seeds <- *simSeedBase + int64(i)
	}
	close(seeds)
	wg.Wait()

	sort.Slice(failures, func(i, j int) bool { return failures[i].seed < failures[j].seed })
	kinds := map[string]int{}
	for i, f := range failures {
		if i < 3 {
			t.Errorf("seed %d (threshold %d, %d machines): %s", f.seed, f.threshold, f.machines, strings.Join(f.report, "\n    "))
		}
		_, msg, _ := strings.Cut(f.report[0], ": ")
		kinds[strings.TrimRight(strings.SplitN(msg, ":", 2)[0], "0123456789")]++
	}
	failed := len(failures)
	t.Logf("sim: seeds %d-%d, %d schedules, %d with a violation", *simSeedBase, *simSeedBase+int64(seedCount)-1, total.seeds, failed)
	t.Logf("sim: %d client operations (%d in doubt), %d compactions, %d snapshots installed, %d membership changes, %d learners added, %d leadership transfers",
		total.ops, total.inDoubt, total.compactions, total.installs, total.membershipChanges, total.learners, total.transfers)
	t.Logf("sim: %d power cuts and %d process crashes, %d of them while installing a leader's snapshot, %d during recovery",
		total.crashes, total.processCrashes, total.crashesInInstall, total.crashesInRecovery)
	if total.wiped > 0 {
		t.Logf("sim: %d nodes lost their disk and came back under their old id", total.wiped)
	}
	steps := make([]string, 0, len(total.cutDuring))
	for k := range total.cutDuring {
		steps = append(steps, k)
	}
	sort.Strings(steps)
	for _, k := range steps {
		t.Logf("sim:   cut at %-28s %6d", k, total.cutDuring[k])
	}
	if failed > 0 {
		t.Errorf("%d of %d schedules found a violation", failed, total.seeds)
		for k, v := range kinds {
			t.Logf("sim:   first violation of %d schedules: %s", v, k)
		}
	}
	// A run that cut no power inside a snapshot proves nothing about snapshots.
	if seedCount >= 100 && (total.installs == 0 || total.crashesInInstall == 0 || total.cutDuring["snapshot write"] == 0) {
		t.Errorf("the schedules never reached a snapshot install or cut power inside a snapshot write")
	}
	return total
}

func TestSimIsDeterministic(t *testing.T) {
	for seed := int64(1); seed <= 12; seed++ {
		a, b := runSim(seed), runSim(seed)
		if a.trace != b.trace || len(a.history) != len(b.history) {
			t.Fatalf("seed %d ran differently the second time", seed)
		}
	}
}

// Every schedule ends by reading each key, and the value read has to be in the
// history the checker sees. A read that only came back with an error proves
// nothing about lost writes. Seed 156899 once deposed its leader just then.
func TestSimChecksEveryFinalRead(t *testing.T) {
	for _, seed := range []int64{156899, 1, 2, 3, 4, 5, 6} {
		w := runSim(seed)
		read := map[string]bool{}
		for _, op := range w.history {
			if op.Client == simClients+1 && !op.InDoubt {
				read[op.Key] = true
			}
		}
		if len(w.violations) == 0 && len(read) != simKeys {
			t.Errorf("seed %d passed with %d of %d final reads checked", seed, len(read), simKeys)
		}
	}
}
