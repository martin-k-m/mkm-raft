package node

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/martin-k-m/quorum/internal/server"
)

// lastPort counts up through 22000 to 31999, which is below the ports that Linux,
// macOS and Windows hand to outgoing connections by default. It starts at a
// random place so that two runs at once rarely meet.
var lastPort = func() *atomic.Uint32 {
	n := new(atomic.Uint32)
	n.Store(rand.Uint32() % 10000)
	return n
}()

// freeAddr returns a loopback address nobody is listening on. The port is not
// held, so it must not be one that a node's own dial can be given before its
// server listens, or while it is stopped.
func freeAddr(t *testing.T) string {
	t.Helper()
	for range 100 {
		addr := fmt.Sprintf("127.0.0.1:%d", 22000+lastPort.Add(1)%10000)
		l, err := net.Listen("tcp", addr)
		if err != nil {
			continue
		}
		l.Close()
		return addr
	}
	t.Fatal("no free port")
	return ""
}

// threeAgents is a real three-node cluster: real sockets, real files.
func threeAgents(t *testing.T) []*Agent {
	t.Helper()
	addrs := map[uint64]string{1: freeAddr(t), 2: freeAddr(t), 3: freeAddr(t)}
	var agents []*Agent
	for id := uint64(1); id <= 3; id++ {
		a := New(server.Config{
			ID: id, Peers: []uint64{1, 2, 3}, Addrs: addrs, DataDir: t.TempDir(),
			ElectionTick: 10, HeartbeatTick: 2, TickInterval: 10 * time.Millisecond,
		}, 500*time.Millisecond)
		t.Cleanup(a.Stop)
		if err := a.Start(); err != nil {
			t.Fatal(err)
		}
		agents = append(agents, a)
	}
	return agents
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func leaderOf(agents []*Agent) *Agent {
	for _, a := range agents {
		if s := a.State(); s.Running && s.Role == "leader" {
			return a
		}
	}
	return nil
}

func put(t *testing.T, agents []*Agent, key, value string) {
	t.Helper()
	waitFor(t, "a write to commit", func() bool {
		l := leaderOf(agents)
		return l != nil && l.Put(key, value) == nil
	})
}

func TestStopAndRestartTheLeader(t *testing.T) {
	agents := threeAgents(t)
	put(t, agents, "a", "1")

	old := leaderOf(agents)
	oldState := old.State()
	old.Stop()
	if s := old.State(); s.Running || !s.Reachable || s.ID != oldState.ID {
		t.Fatalf("stopped node state = %+v", s)
	}
	if err := old.Put("a", "x"); !errors.Is(err, ErrStopped) {
		t.Fatalf("put on a stopped node = %v, want ErrStopped", err)
	}

	put(t, agents, "b", "2")
	if term := leaderOf(agents).State().Term; term <= oldState.Term {
		t.Fatalf("new leader's term %d is not above %d", term, oldState.Term)
	}

	if err := old.Start(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the restarted node to catch up", func() bool {
		s := old.State()
		return s.Running && s.Applied >= leaderOf(agents).State().Applied
	})
	v, found, err := leaderOf(agents).Get("b")
	if err != nil || !found || v != "2" {
		t.Fatalf("get b = %q, %v, %v", v, found, err)
	}
}

func TestAFollowerNamesTheLeader(t *testing.T) {
	agents := threeAgents(t)
	put(t, agents, "a", "1")
	// A write needs only the leader and one follower, so the other follower may
	// not have heard from the leader yet. Wait until every node names it.
	var leader uint64
	waitFor(t, "every node to name the leader", func() bool {
		l := leaderOf(agents)
		if l == nil {
			return false
		}
		leader = l.State().ID
		for _, a := range agents {
			if a.State().Leader != leader {
				return false
			}
		}
		return true
	})
	for _, a := range agents {
		if a.State().ID == leader {
			continue
		}
		var nl *NotLeaderError
		if err := a.Put("a", "2"); !errors.As(err, &nl) || nl.Leader != leader {
			t.Fatalf("follower put = %v, want NotLeaderError naming %d", err, leader)
		}
		if _, _, err := a.Get("a"); !errors.As(err, &nl) || nl.Leader != leader {
			t.Fatalf("follower get = %v, want NotLeaderError naming %d", err, leader)
		}
	}
}

// The server blocks a write for as long as there is no majority. The agent must
// not, and must not claim the write failed: here it commits afterwards.
func TestAWriteWithoutAMajorityTimesOutAndCanStillCommit(t *testing.T) {
	agents := threeAgents(t)
	put(t, agents, "a", "1")
	leader := leaderOf(agents)
	var others []*Agent
	for _, a := range agents {
		if a != leader {
			others = append(others, a)
			a.Stop()
		}
	}
	if err := leader.Put("a", "late"); !errors.Is(err, ErrUnconfirmed) {
		t.Fatalf("put without a majority = %v, want ErrUnconfirmed", err)
	}
	if err := others[0].Start(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the old write to appear", func() bool {
		l := leaderOf(agents)
		if l == nil {
			return false
		}
		v, _, err := l.Get("a")
		return err == nil && v == "late"
	})
}

func TestHTTP(t *testing.T) {
	agents := threeAgents(t)
	put(t, agents, "seed", "1")
	srv := httptest.NewServer(leaderOf(agents).Handler())
	defer srv.Close()

	do := func(method, path, body string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var b strings.Builder
		fmt.Fprint(&b, res.Header.Get("Content-Type"), " ")
		buf := make([]byte, 4096)
		n, _ := res.Body.Read(buf)
		b.Write(buf[:n])
		return res.StatusCode, b.String()
	}

	for _, c := range []struct {
		method, path, body string
		status             int
		contains           string
	}{
		{"GET", "/status", "", 200, `"role":"leader"`},
		{"PUT", "/kv?key=k", `{"value":"v"}`, 200, `"ok":true`},
		{"GET", "/kv?key=k", "", 200, `"value":"v"`},
		{"GET", "/kv?key=missing", "", 200, `"found":false`},
		{"PUT", "/kv", `{"value":"v"}`, 400, "key"},
		{"PUT", "/kv?key=k", `nonsense`, 400, "value"},
		{"POST", "/stop", "", 200, `"running":false`},
		{"GET", "/kv?key=k", "", 503, "stopped"},
		{"POST", "/start", "", 200, `"running":true`},
	} {
		status, body := do(c.method, c.path, c.body)
		if status != c.status || !strings.Contains(body, c.contains) {
			t.Errorf("%s %s = %d %s; want %d containing %q", c.method, c.path, status, body, c.status, c.contains)
		}
	}
}
