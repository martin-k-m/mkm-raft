package api

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/martin-k-m/quorum/dashboard/internal/cluster"
	"github.com/martin-k-m/quorum/dashboard/internal/store"
)

// fakeNode stands in for a node agent.
type fakeNode struct {
	mu    sync.Mutex
	state cluster.NodeState
	calls []string
	kv    func(w http.ResponseWriter, r *http.Request)
	srv   *httptest.Server
}

func newFake(t *testing.T, state cluster.NodeState) *fakeNode {
	f := &fakeNode{state: state}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if r.URL.Path == "/status" {
			json.NewEncoder(w).Encode(f.state)
			return
		}
		f.calls = append(f.calls, r.Method+" "+r.URL.RequestURI())
		switch r.URL.Path {
		case "/stop":
			f.state.Running = false
		case "/start":
			f.state.Running = true
		case "/kv":
			if f.kv != nil {
				f.kv(w, r)
				return
			}
			io.WriteString(w, `{"ok":true,"found":true,"value":"v"}`)
			return
		}
		json.NewEncoder(w).Encode(f.state)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeNode) called() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

func node(id uint64, role string) cluster.NodeState {
	return cluster.NodeState{ID: id, Reachable: true, Running: true, Role: role, Term: 1}
}

type rig struct {
	api    *Server
	nodes  []*fakeNode
	events *store.Memory
	url    string
}

// newRig has node 2 as leader.
func newRig(t *testing.T) *rig {
	r := &rig{events: &store.Memory{}}
	urls := map[uint64]string{}
	for i, role := range []string{"follower", "leader", "follower"} {
		f := newFake(t, node(uint64(i+1), role))
		r.nodes = append(r.nodes, f)
		urls[uint64(i+1)] = f.srv.URL
	}
	r.api = New(urls, r.events)
	srv := httptest.NewServer(r.api.Handler(http.NotFoundHandler()))
	t.Cleanup(srv.Close)
	r.url = srv.URL
	r.api.Poll(context.Background())
	return r
}

func (r *rig) do(t *testing.T, method, path, contentType, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, r.url+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(b)
}

const jsonType = "application/json"

func (r *rig) kinds(t *testing.T) []string {
	t.Helper()
	events, err := r.events.Recent(context.Background(), 100)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for i := len(events) - 1; i >= 0; i-- {
		out = append(out, events[i].Kind)
	}
	return out
}

func TestClusterListsEveryNodeAndMarksTheUnreachable(t *testing.T) {
	r := newRig(t)
	r.nodes[2].srv.Close()
	r.api.Poll(context.Background())
	status, body := r.do(t, "GET", "/api/cluster", "", "")
	var got []cluster.NodeState
	if err := json.Unmarshal([]byte(body), &got); err != nil || status != 200 {
		t.Fatalf("%d %s", status, body)
	}
	if len(got) != 3 || got[0].ID != 1 || got[1].Role != "leader" || got[2].ID != 3 || got[2].Reachable {
		t.Fatalf("cluster = %+v", got)
	}
	if k := strings.Join(r.kinds(t), " "); k != "node_down" {
		t.Fatalf("events = %q", k)
	}
}

func TestStopAndStartAreForwardedAndRecorded(t *testing.T) {
	r := newRig(t)
	for _, action := range []string{"stop", "start"} {
		if status, body := r.do(t, "POST", "/api/nodes/3/"+action, jsonType, ""); status != 200 {
			t.Fatalf("%s = %d %s", action, status, body)
		}
	}
	if got := strings.Join(r.nodes[2].called(), ","); got != "POST /stop,POST /start" {
		t.Fatalf("node 3 saw %q", got)
	}
	// The API polls straight after acting, so the effect is recorded at once.
	if k := strings.Join(r.kinds(t), " "); k != "stop_requested node_down start_requested node_up" {
		t.Fatalf("events = %q", k)
	}
}

// Another web page can make a browser POST here without asking first, unless the
// request needs a header that triggers a CORS preflight.
func TestWritesNeedAJSONContentType(t *testing.T) {
	r := newRig(t)
	for _, c := range []struct{ method, path, contentType string }{
		{"POST", "/api/nodes/1/stop", ""},
		{"POST", "/api/nodes/1/stop", "text/plain"},
		{"PUT", "/api/kv/k", "text/plain"},
	} {
		if status, _ := r.do(t, c.method, c.path, c.contentType, `{"value":"v"}`); status != 415 {
			t.Errorf("%s %s with %q = %d, want 415", c.method, c.path, c.contentType, status)
		}
	}
	if got := r.nodes[0].called(); len(got) != 0 {
		t.Fatalf("node 1 was called: %v", got)
	}
}

func TestBadRequests(t *testing.T) {
	r := newRig(t)
	for _, c := range []struct {
		method, path, body string
		want               int
	}{
		{"POST", "/api/nodes/9/stop", "", 404},
		{"POST", "/api/nodes/x/stop", "", 404},
		{"POST", "/api/nodes/1/explode", "", 404},
		{"PUT", "/api/kv/k", "nonsense", 400},
		{"PUT", "/api/kv/k", `{"value":"` + strings.Repeat("x", 5000) + `"}`, 400},
		{"GET", "/api/events?limit=-1", "", 400},
		{"GET", "/api/nothing", "", 404},
	} {
		if status, body := r.do(t, c.method, c.path, jsonType, c.body); status != c.want {
			t.Errorf("%s %s = %d %s, want %d", c.method, c.path, status, body, c.want)
		}
	}
}

func TestPutAndGetGoToTheLeader(t *testing.T) {
	r := newRig(t)
	if status, body := r.do(t, "PUT", "/api/kv/color", jsonType, `{"value":"red"}`); status != 200 {
		t.Fatalf("put = %d %s", status, body)
	}
	status, body := r.do(t, "GET", "/api/kv/color", "", "")
	if status != 200 || !strings.Contains(body, `"value":"v"`) {
		t.Fatalf("get = %d %s", status, body)
	}
	if got := strings.Join(r.nodes[1].called(), ","); got != "PUT /kv?key=color,GET /kv?key=color" {
		t.Fatalf("leader saw %q", got)
	}
	if len(r.nodes[0].called())+len(r.nodes[2].called()) != 0 {
		t.Fatal("a follower was called")
	}
	if k := strings.Join(r.kinds(t), " "); k != "put" {
		t.Fatalf("events = %q", k)
	}
}

func TestPutFollowsTheLeaderHint(t *testing.T) {
	r := newRig(t)
	r.nodes[1].kv = func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusConflict)
		io.WriteString(w, `{"error":"not the leader","leader":3}`)
	}
	if status, body := r.do(t, "PUT", "/api/kv/k", jsonType, `{"value":"v"}`); status != 200 {
		t.Fatalf("put = %d %s", status, body)
	}
	if got := len(r.nodes[2].called()); got != 1 {
		t.Fatalf("node 3 saw %d calls", got)
	}
}

func TestPutWithNoLeaderSaysSo(t *testing.T) {
	r := newRig(t)
	r.nodes[1].mu.Lock()
	r.nodes[1].state.Role = "follower"
	r.nodes[1].mu.Unlock()
	r.api.Poll(context.Background())
	status, body := r.do(t, "PUT", "/api/kv/k", jsonType, `{"value":"v"}`)
	if status != 503 || !strings.Contains(body, "no leader") {
		t.Fatalf("put = %d %s", status, body)
	}
}

func TestAnUnconfirmedWriteIsPassedThroughAndNotRecordedAsDone(t *testing.T) {
	r := newRig(t)
	r.nodes[1].kv = func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusGatewayTimeout)
		io.WriteString(w, `{"error":"not confirmed"}`)
	}
	status, body := r.do(t, "PUT", "/api/kv/k", jsonType, `{"value":"v"}`)
	if status != 504 || !strings.Contains(body, "not confirmed") {
		t.Fatalf("put = %d %s", status, body)
	}
	if k := strings.Join(r.kinds(t), " "); k != "put_unconfirmed" {
		t.Fatalf("events = %q", k)
	}
}

func TestEventsEndpoint(t *testing.T) {
	r := newRig(t)
	r.do(t, "POST", "/api/nodes/1/stop", jsonType, "")
	status, body := r.do(t, "GET", "/api/events?limit=10", "", "")
	var got []cluster.Event
	if err := json.Unmarshal([]byte(body), &got); err != nil || status != 200 || len(got) != 2 ||
		got[0].Kind != "node_down" || got[1].Kind != "stop_requested" {
		t.Fatalf("%d %s", status, body)
	}
}

func TestStreamSendsTheClusterThenWhatHappens(t *testing.T) {
	r := newRig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", r.url+"/api/stream", nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if ct := res.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content type %q", ct)
	}
	lines := bufio.NewScanner(res.Body)
	next := func(name string) string {
		t.Helper()
		for lines.Scan() {
			if lines.Text() == "event: "+name && lines.Scan() {
				return strings.TrimPrefix(lines.Text(), "data: ")
			}
		}
		t.Fatalf("stream ended before a %q message: %v", name, lines.Err())
		return ""
	}
	if first := next("cluster"); !strings.Contains(first, `"role":"leader"`) {
		t.Fatalf("first message = %s", first)
	}
	r.nodes[0].mu.Lock()
	r.nodes[0].state.Running = false
	r.nodes[0].mu.Unlock()
	r.api.Poll(context.Background())
	if e := next("history"); !strings.Contains(e, `"node_down"`) {
		t.Fatalf("history message = %s", e)
	}
}

// A poll that is cut short (the browser left, or we are shutting down) has not
// seen anything, so it must not report every node as down.
func TestACancelledPollRecordsNothing(t *testing.T) {
	r := newRig(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r.api.Poll(ctx)
	if k := r.kinds(t); len(k) != 0 {
		t.Fatalf("events = %v", k)
	}
	if _, body := r.do(t, "GET", "/api/cluster", "", ""); strings.Contains(body, `"reachable":false`) {
		t.Fatalf("cluster = %s", body)
	}
}

func TestAValueThatGrowsWhenEscapedSurvivesARead(t *testing.T) {
	r := newRig(t)
	long := strings.Repeat("\\u003c", 4000)
	r.nodes[1].kv = func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, `{"found":true,"value":"`+long+`"}`)
	}
	_, body := r.do(t, "GET", "/api/kv/k", "", "")
	if !json.Valid([]byte(body)) {
		t.Fatalf("reply was cut off at %d bytes", len(body))
	}
}
