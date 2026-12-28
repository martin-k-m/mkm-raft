// Command demo runs a real cluster on this machine and measures it: it builds
// cmd/quorum, starts each node as its own process on loopback, kills the leader
// under write load, brings it back, checks that every acknowledged write is
// still there, then measures throughput, latency and memory.
//
//	go run ./cmd/demo            # about a minute or less
//	go run ./cmd/demo -short     # fewer writes, for CI
//	go run ./cmd/demo -nodes 5
//
// Run it from the repository root. It puts its data in ./demo-data-* and removes
// it, with the processes, when it ends, fails or is interrupted.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"net"
	"net/rpc"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/martin-k-m/quorum/internal/fsm"
)

const (
	rpcTimeout = 3 * time.Second
	valueSize  = 128
)

var clientCounts = []int{1, 16, 64}

// The reply shapes of the server's RPCs; see cmd/quorum for why clients
// declare their own.
type proposeArgs struct{ Data []byte }
type proposeReply struct {
	Applied    bool
	LeaderHint uint64
	Err        string
}
type getArgs struct{ Key []byte }
type getReply struct {
	Value      []byte
	Found      bool
	LeaderHint uint64
	Err        string
}
type membersArgs struct{}
type membersReply struct {
	Voters   []uint64
	Outgoing []uint64
	Leader   uint64
	Role     string
}
type slowestSyncArgs struct{}
type slowestSyncReply struct{ Took time.Duration }
type transferArgs struct{ To uint64 }
type transferReply struct {
	LeaderHint uint64
	Err        string
}

func main() {
	nodes := flag.Int("nodes", 3, "cluster size: 3 or 5")
	short := flag.Bool("short", false, "fewer writes and shorter measurements")
	flag.Parse()
	if *nodes != 3 && *nodes != 5 {
		fmt.Fprintln(os.Stderr, "demo: -nodes must be 3 or 5")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	if err := run(ctx, *nodes, *short); err != nil {
		fmt.Fprintln(os.Stderr, "demo: FAILED:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, n int, short bool) (err error) {
	// The settings that differ between the two modes. The restarted node has to miss
	// two thresholds of writes to need a snapshot: up to one since the last snapshot,
	// and one of trailing entries.
	threshold, writesWhileDown, window := 1000, 2000, 3*time.Second
	if short {
		threshold, writesWhileDown, window = 200, 400, 500*time.Millisecond
	}
	started := time.Now()

	// In the current directory and not the system temp directory, which on some
	// Linux systems is held in memory, where fsync costs nothing.
	dir, err := os.MkdirTemp(".", "demo-data-")
	if err != nil {
		return err
	}
	c := &cluster{dir: dir, threshold: threshold, nodes: map[uint64]*node{}}
	defer func() {
		if err != nil {
			c.printLogs()
		}
		c.killAll()
		if rmErr := os.RemoveAll(dir); rmErr != nil && err == nil {
			err = rmErr
		}
	}()

	printMachine()
	c.bin, err = filepath.Abs(filepath.Join(dir, "quorum"))
	if err != nil {
		return err
	}
	if runtime.GOOS == "windows" {
		c.bin += ".exe"
	}
	build := exec.CommandContext(ctx, "go", "build", "-o", c.bin, "./cmd/quorum")
	if out, err := build.CombinedOutput(); err != nil {
		return fmt.Errorf("build cmd/quorum (run this from the repository root): %v\n%s", err, out)
	}
	if err := c.start(n); err != nil {
		return err
	}
	leader, err := c.leader(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("\n%d nodes running as %d processes, snapshot every %d entries. Node %d leads.\n", n, n, threshold, leader)

	// 1. One write and one read.
	cl := c.client(ctx)
	defer cl.close()
	if err := cl.put("hello", "world"); err != nil {
		return fmt.Errorf("first write: %w", err)
	}
	v, err := cl.get("hello")
	if err != nil {
		return fmt.Errorf("first read: %w", err)
	}
	fmt.Printf("put hello=world, get hello -> %q\n", v)

	// 2. Kill the leader while clients write.
	w := c.startWriters(ctx, 8)
	defer w.stop()
	if err := w.waitFor(ctx, w.count()+300); err != nil {
		return err
	}
	leader, err = c.leader(ctx)
	if err != nil {
		return err
	}
	killedAt := w.markKill()
	c.kill(leader)
	fmt.Printf("\nkill -9 node %d (the leader) while 8 clients write\n", leader)
	recovered, err := w.firstAfterKill(ctx)
	if err != nil {
		return err
	}
	newLeader, err := c.leader(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("failover: %s until a write was acknowledged again (node %d leads)\n", ms(recovered.Sub(killedAt)), newLeader)

	// Enough writes that the others drop log entries the dead node still needs.
	atFailover := w.count()
	if err := w.waitFor(ctx, atFailover+writesWhileDown); err != nil {
		return err
	}

	// 3. Restart it, make it the leader, and read everything back from it.
	w.stop()
	missed := w.count() - atFailover
	restartedAt := time.Now()
	if err := c.launch(leader); err != nil {
		return err
	}
	fmt.Printf("restart node %d: it missed at least %d writes, so it needs a snapshot from the leader\n", leader, missed)
	if err := c.makeLeader(ctx, leader); err != nil {
		return err
	}
	fmt.Printf("node %d caught up and took the lead back in %s\n", leader, ms(time.Since(restartedAt)))
	acked := w.acked()
	if err := c.verify(ctx, acked, 16); err != nil {
		return err
	}
	fmt.Printf("read %d acknowledged writes back from node %d: 0 lost, 0 wrong\n", len(acked), leader)

	// 4. Throughput and latency.
	fmt.Printf("\n%d byte values, %s per row, all reads and writes at the leader\n", valueSize, window)
	fmt.Println("| op    | clients | per second |      p50 |      p99 | slowest fsync |")
	fmt.Println("|-------|--------:|-----------:|---------:|---------:|--------------:|")
	for _, op := range []string{"write", "read"} {
		for _, clients := range clientCounts {
			r, err := c.measure(ctx, op == "read", clients, window)
			if err != nil {
				return err
			}
			fmt.Printf("| %-5s | %7d | %10.0f | %8s | %8s | %13s |", op, clients, r.rate, ms(r.p50), ms(r.p99), ms(r.slowestSync))
			if r.failed > 0 {
				fmt.Printf(" %d failed", r.failed)
			}
			fmt.Println()
		}
	}

	// 5. Memory.
	fmt.Print("\nresident memory:")
	for id := uint64(1); id <= uint64(n); id++ {
		fmt.Printf(" node %d %s", id, rss(c.nodes[id].cmd.Process.Pid))
		if id < uint64(n) {
			fmt.Print(",")
		}
	}
	fmt.Printf("\n\nOne machine, loopback: no real network. All nodes share one disk.\nDone in %s. Processes and data are removed.\n", time.Since(started).Round(time.Second))
	return nil
}

func ms(d time.Duration) string {
	return fmt.Sprintf("%.1f ms", float64(d)/float64(time.Millisecond))
}

// --- processes --------------------------------------------------------------

type node struct {
	cmd  *exec.Cmd
	done chan struct{} // closed once the process has been reaped
	log  *tail
}

type cluster struct {
	bin, dir  string
	threshold int
	peers     string
	addrs     map[uint64]string
	nodes     map[uint64]*node // only the main goroutine touches this
}

// start picks free ports and launches n nodes. The ports are below the range
// the system hands to outgoing connections, so that nothing can take a dead
// node's port before it is restarted.
func (c *cluster) start(n int) error {
	c.addrs = map[uint64]string{}
	var peers []string
	var held []net.Listener
	for tries := 0; len(held) < n; tries++ {
		if tries == 1000 {
			return errors.New("no free ports between 20000 and 30000")
		}
		addr := fmt.Sprintf("127.0.0.1:%d", 20000+rand.Intn(10000))
		l, err := net.Listen("tcp", addr)
		if err != nil {
			continue
		}
		held = append(held, l)
		id := uint64(len(held))
		c.addrs[id] = addr
		peers = append(peers, fmt.Sprintf("%d=%s", id, addr))
	}
	for _, l := range held {
		l.Close()
	}
	c.peers = strings.Join(peers, ",")
	for id := uint64(1); id <= uint64(n); id++ {
		if err := c.launch(id); err != nil {
			return err
		}
	}
	return nil
}

func (c *cluster) launch(id uint64) error {
	log := &tail{}
	if old := c.nodes[id]; old != nil {
		log = old.log
	}
	cmd := exec.Command(c.bin, "serve",
		"-id", strconv.FormatUint(id, 10), "-peers", c.peers,
		"-data", filepath.Join(c.dir, fmt.Sprintf("node%d", id)),
		"-snapshot-threshold", strconv.Itoa(c.threshold))
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start node %d: %w", id, err)
	}
	nd := &node{cmd: cmd, done: make(chan struct{}), log: log}
	go func() {
		_ = cmd.Wait() // a killed node always reports an error here
		close(nd.done)
	}()
	c.nodes[id] = nd
	return nil
}

func (c *cluster) kill(id uint64) {
	_ = c.nodes[id].cmd.Process.Kill() // fails only if it already exited
	<-c.nodes[id].done
}

func (c *cluster) killAll() {
	for id := range c.nodes {
		c.kill(id)
	}
}

func (c *cluster) printLogs() {
	for id, nd := range c.nodes {
		if s := nd.log.String(); s != "" {
			fmt.Fprintf(os.Stderr, "--- node %d output ---\n%s\n", id, s)
		}
	}
}

// tail keeps the end of a node's output in memory, to show if the demo fails.
type tail struct {
	mu sync.Mutex
	b  []byte
}

func (t *tail) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.b = append(t.b, p...)
	if len(t.b) > 4096 {
		t.b = t.b[len(t.b)-4096:]
	}
	return len(p), nil
}

func (t *tail) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return string(t.b)
}

// --- client -----------------------------------------------------------------

// client is one caller with its own connections. It follows the leader and
// gives up on a call after rpcTimeout, which the command line does not do.
type client struct {
	ctx    context.Context
	addrs  map[uint64]string // never written after start
	conns  map[uint64]*rpc.Client
	leader uint64
}

func (c *cluster) client(ctx context.Context) *client {
	return &client{ctx: ctx, addrs: c.addrs, conns: map[uint64]*rpc.Client{}}
}

func (cl *client) close() {
	for id := range cl.conns {
		cl.drop(id)
	}
}

func (cl *client) drop(id uint64) {
	if conn := cl.conns[id]; conn != nil {
		conn.Close()
		delete(cl.conns, id)
	}
}

func (cl *client) call(id uint64, method string, args, reply any) error {
	conn := cl.conns[id]
	if conn == nil {
		nc, err := net.DialTimeout("tcp", cl.addrs[id], rpcTimeout)
		if err != nil {
			return err
		}
		conn = rpc.NewClient(nc)
		cl.conns[id] = conn
	}
	timer := time.NewTimer(rpcTimeout)
	defer timer.Stop()
	var err error
	select {
	case done := <-conn.Go(method, args, reply, make(chan *rpc.Call, 1)).Done:
		err = done.Error
	case <-timer.C:
		err = fmt.Errorf("%s: no answer from node %d in %s", method, id, rpcTimeout)
	case <-cl.ctx.Done():
		err = cl.ctx.Err()
	}
	if err != nil {
		cl.drop(id)
	}
	return err
}

// findLeader asks every node and returns the one that says it leads.
func (cl *client) findLeader() (uint64, bool) {
	for id := uint64(1); id <= uint64(len(cl.addrs)); id++ {
		var r membersReply
		if cl.call(id, "Node.Members", membersArgs{}, &r) == nil && r.Role == "leader" {
			cl.leader = id
			return id, true
		}
	}
	return 0, false
}

var errNoLeader = errors.New("no leader")

func (cl *client) toLeader(method string, args, reply any) error {
	if cl.leader == 0 {
		if _, ok := cl.findLeader(); !ok {
			return errNoLeader
		}
	}
	err := cl.call(cl.leader, method, args, reply)
	if err != nil {
		cl.leader = 0
	}
	return err
}

// put returns nil only when the cluster has acknowledged the write.
func (cl *client) put(key, value string) error {
	var r proposeReply
	if err := cl.toLeader("Node.Propose", proposeArgs{Data: fsm.EncodePut([]byte(key), []byte(value))}, &r); err != nil {
		return err
	}
	if !r.Applied {
		cl.leader = 0
		return fmt.Errorf("write not acknowledged: %s", r.Err)
	}
	return nil
}

func (cl *client) get(key string) (string, error) {
	var r getReply
	if err := cl.toLeader("Node.Get", getArgs{Key: []byte(key)}, &r); err != nil {
		return "", err
	}
	if r.Err != "" {
		cl.leader = 0
		return "", errors.New(r.Err)
	}
	if !r.Found {
		return "", fmt.Errorf("key %q not found", key)
	}
	return string(r.Value), nil
}

// leader waits for some node to lead.
func (c *cluster) leader(ctx context.Context) (uint64, error) {
	cl := c.client(ctx)
	defer cl.close()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); {
		if id, ok := cl.findLeader(); ok {
			return id, nil
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	return 0, errors.New("no leader after 20s")
}

// makeLeader hands leadership to id. A leader only does that once id holds the
// whole log, so success means the node has caught up.
func (c *cluster) makeLeader(ctx context.Context, id uint64) error {
	cl := c.client(ctx)
	defer cl.close()
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline) && ctx.Err() == nil; {
		now, err := c.leader(ctx)
		if err != nil {
			return err
		}
		if now == id {
			return nil
		}
		var r transferReply
		// A refused or abandoned transfer is simply asked for again.
		_ = cl.call(now, "Node.TransferLeadership", transferArgs{To: id}, &r)
		for i := 0; i < 100; i++ {
			var m membersReply
			if cl.call(id, "Node.Members", membersArgs{}, &m) == nil && m.Role == "leader" {
				return nil
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	return fmt.Errorf("node %d did not catch up and take the lead in 30s", id)
}

// --- writes that must survive -----------------------------------------------

type writers struct {
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu        sync.Mutex
	done      map[string]string // every acknowledged write
	killedAt  time.Time
	recovered time.Time // first acknowledgement of a write sent after the kill
}

// startWriters writes new keys until stopped. Only acknowledged writes are
// recorded; a failed one may or may not have happened and is not counted.
func (c *cluster) startWriters(ctx context.Context, n int) *writers {
	ctx, cancel := context.WithCancel(ctx)
	w := &writers{cancel: cancel, done: map[string]string{}}
	for i := 0; i < n; i++ {
		cl := c.client(ctx)
		w.wg.Add(1)
		go func(worker int) {
			defer w.wg.Done()
			defer cl.close()
			for seq := 0; ctx.Err() == nil; seq++ {
				key := fmt.Sprintf("ack-%d-%d", worker, seq)
				value := "value of " + key
				sent := time.Now()
				if err := cl.put(key, value); err != nil {
					time.Sleep(10 * time.Millisecond)
					continue
				}
				w.mu.Lock()
				w.done[key] = value
				if !w.killedAt.IsZero() && w.recovered.IsZero() && sent.After(w.killedAt) {
					w.recovered = time.Now()
				}
				w.mu.Unlock()
			}
		}(i)
	}
	return w
}

// stop waits for the writers. A write in flight is abandoned, not recorded.
func (w *writers) stop() {
	w.cancel()
	w.wg.Wait()
}

func (w *writers) count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.done)
}

func (w *writers) acked() map[string]string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.done // only read after stop
}

func (w *writers) markKill() time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.killedAt = time.Now()
	return w.killedAt
}

func (w *writers) waitFor(ctx context.Context, n int) error {
	for deadline := time.Now().Add(time.Minute); w.count() < n; time.Sleep(5 * time.Millisecond) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("only %d of %d writes acknowledged after a minute", w.count(), n)
		}
	}
	return nil
}

func (w *writers) firstAfterKill(ctx context.Context) (time.Time, error) {
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if ctx.Err() != nil {
			return time.Time{}, ctx.Err()
		}
		w.mu.Lock()
		at := w.recovered
		w.mu.Unlock()
		if !at.IsZero() {
			return at, nil
		}
	}
	return time.Time{}, errors.New("no write was acknowledged in the 30s after the kill")
}

// verify reads every acknowledged key back from the leader.
func (c *cluster) verify(ctx context.Context, want map[string]string, readers int) error {
	keys := make(chan string, len(want))
	for k := range want {
		keys <- k
	}
	close(keys)
	errs := make(chan error, readers)
	for i := 0; i < readers; i++ {
		cl := c.client(ctx)
		go func() {
			defer cl.close()
			for k := range keys {
				got, err := cl.get(k)
				if err == nil && got != want[k] {
					err = fmt.Errorf("got %q, want %q", got, want[k])
				}
				if err != nil {
					errs <- fmt.Errorf("acknowledged write %q: %w", k, err)
					return
				}
			}
			errs <- nil
		}()
	}
	var first error
	for i := 0; i < readers; i++ {
		if err := <-errs; err != nil && first == nil {
			first = err
		}
	}
	return first
}

// --- measurement ------------------------------------------------------------

type result struct {
	rate     float64
	p50, p99 time.Duration
	failed   int
	// slowestSync is the slowest disk sync on any node during the run. A node
	// waits for it, so a p99 near this number means the disk, not the protocol.
	slowestSync time.Duration
}

// slowestSync asks every node for its slowest disk sync since the last time.
func (cl *client) slowestSync() (time.Duration, error) {
	var worst time.Duration
	for id := range cl.addrs {
		var r slowestSyncReply
		if err := cl.call(id, "Node.SlowestSync", slowestSyncArgs{}, &r); err != nil {
			return 0, err
		}
		worst = max(worst, r.Took)
	}
	return worst, nil
}

// measure runs one kind of operation from some number of clients for window,
// after a short warmup that opens the connections.
func (c *cluster) measure(ctx context.Context, read bool, clients int, window time.Duration) (result, error) {
	value := strings.Repeat("x", valueSize)
	// A fixed set of keys, so the store and its snapshots stay the same size.
	const keys = 1000
	cl := c.client(ctx)
	defer cl.close()
	if read {
		for i := 0; i < keys; i++ {
			if err := cl.put("bench-"+strconv.Itoa(i), value); err != nil {
				return result{}, fmt.Errorf("prepare reads: %w", err)
			}
		}
	}

	if _, err := cl.slowestSync(); err != nil { // forget what came before
		return result{}, err
	}
	var (
		mu     sync.Mutex
		lat    []time.Duration
		failed int
		wg     sync.WaitGroup
	)
	start := time.Now().Add(200 * time.Millisecond)
	end := start.Add(window)
	var last time.Time
	for i := 0; i < clients; i++ {
		cl := c.client(ctx)
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			defer cl.close()
			var local []time.Duration
			bad := 0
			var finished time.Time
			for seq := worker; ctx.Err() == nil; seq += clients {
				sent := time.Now()
				if sent.After(end) {
					break
				}
				key := "bench-" + strconv.Itoa(seq%keys)
				var err error
				if read {
					_, err = cl.get(key)
				} else {
					err = cl.put(key, value)
				}
				if sent.Before(start) {
					continue
				}
				if err != nil {
					bad++
					continue
				}
				finished = time.Now()
				local = append(local, finished.Sub(sent))
			}
			mu.Lock()
			defer mu.Unlock()
			lat = append(lat, local...)
			failed += bad
			if finished.After(last) {
				last = finished
			}
		}(i)
	}
	wg.Wait()
	if ctx.Err() != nil {
		return result{}, ctx.Err()
	}
	if len(lat) == 0 {
		return result{}, errors.New("no operation succeeded while measuring")
	}
	slowest, err := cl.slowestSync()
	if err != nil {
		return result{}, err
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	// Nearest rank, as in internal/server/bench_test.go.
	pct := func(p float64) time.Duration { return lat[min(int(p*float64(len(lat))), len(lat)-1)] }
	return result{
		rate: float64(len(lat)) / last.Sub(start).Seconds(),
		p50:  pct(0.50), p99: pct(0.99), failed: failed, slowestSync: slowest,
	}, nil
}

// --- the machine ------------------------------------------------------------

func printMachine() {
	cpu := "unknown CPU"
	if b, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			if name, v, ok := strings.Cut(line, ":"); ok && strings.TrimSpace(name) == "model name" {
				cpu = strings.TrimSpace(v)
				break
			}
		}
	} else if b, err := exec.Command("sysctl", "-n", "machdep.cpu.brand_string").Output(); err == nil {
		cpu = strings.TrimSpace(string(b))
	}
	goos := runtime.GOOS + "/" + runtime.GOARCH
	if b, err := os.ReadFile("/proc/version"); err == nil && strings.Contains(strings.ToLower(string(b)), "microsoft") {
		goos += " under WSL2"
	}
	fmt.Printf("machine: %s, %d logical CPUs, %s, %s\n", cpu, runtime.NumCPU(), goos, runtime.Version())
}

// rss is a process's resident memory, from /proc on Linux and ps elsewhere.
func rss(pid int) string {
	kb := 0
	if b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid)); err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			if f := strings.Fields(line); len(f) >= 2 && f[0] == "VmRSS:" {
				kb, _ = strconv.Atoi(f[1])
			}
		}
	} else if b, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output(); err == nil {
		kb, _ = strconv.Atoi(strings.TrimSpace(string(b)))
	}
	if kb == 0 {
		return "not measured"
	}
	return fmt.Sprintf("%.0f MiB", float64(kb)/1024)
}
