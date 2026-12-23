// Package api is the dashboard's REST API and live stream. It holds no cluster
// state of its own beyond the last poll.
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/martin-k-m/quorum/dashboard/internal/cluster"
	"github.com/martin-k-m/quorum/dashboard/internal/store"
)

const (
	maxBody = 4 << 10
	// JSON escaping can make a value several times longer on the way back.
	maxReply = 64 << 10
)

// Server polls the node agents and serves what it sees.
type Server struct {
	nodes  map[uint64]string
	ids    []uint64
	events store.Store
	// The timeout for one call to an agent must be longer than the agent's own
	// put and get timeout, or "unconfirmed" turns into "unreachable".
	calls *http.Client
	polls *http.Client

	pollMu  sync.Mutex // one poll at a time, so events stay in order
	tracker cluster.Tracker

	mu   sync.Mutex
	last []cluster.NodeState
	subs map[chan message]bool
}

type message struct {
	name string
	data []byte
}

// New takes each node's id and the base URL of its agent.
func New(nodes map[uint64]string, st store.Store) *Server {
	return &Server{
		nodes:  nodes,
		ids:    slices.Sorted(maps.Keys(nodes)),
		events: st,
		calls:  &http.Client{Timeout: 5 * time.Second},
		polls:  &http.Client{Timeout: 500 * time.Millisecond},
		last:   []cluster.NodeState{},
		subs:   map[chan message]bool{},
	}
}

// Run polls until ctx ends.
func (s *Server) Run(ctx context.Context, every time.Duration) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		s.Poll(ctx)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// Poll asks every node once, records what changed and tells the listeners.
func (s *Server) Poll(ctx context.Context) {
	s.pollMu.Lock()
	defer s.pollMu.Unlock()

	states := make([]cluster.NodeState, len(s.ids))
	var wg sync.WaitGroup
	for i, id := range s.ids {
		wg.Go(func() { states[i] = s.status(ctx, id) })
	}
	wg.Wait()
	if ctx.Err() != nil {
		return // cut short: what looks down may only be unasked
	}

	s.mu.Lock()
	s.last = states
	s.mu.Unlock()
	s.publish("cluster", states)
	for _, e := range s.tracker.Observe(states) {
		s.record(ctx, e)
	}
}

// status is one node's state. A node that does not answer properly is reported
// as unreachable rather than as an error.
func (s *Server) status(ctx context.Context, id uint64) cluster.NodeState {
	down := cluster.NodeState{ID: id}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.nodes[id]+"/status", nil)
	if err != nil {
		return down
	}
	res, err := s.polls.Do(req)
	if err != nil {
		return down
	}
	defer res.Body.Close()
	var st cluster.NodeState
	if res.StatusCode != http.StatusOK || json.NewDecoder(res.Body).Decode(&st) != nil || st.ID != id {
		return down
	}
	return st
}

// record stores an event and streams it. A database that is down loses the
// history, not the live view.
func (s *Server) record(ctx context.Context, e cluster.Event) {
	// It happened, so store it even if the caller has gone, but do not let a
	// hung database stop the polling.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	saved, err := s.events.Append(ctx, e)
	if err != nil {
		log.Printf("store event %q: %v", e.Message, err)
		return
	}
	s.publish("history", saved)
}

// publish sends to every listener. One that has fallen behind is dropped: the
// browser reconnects and reads the history again, so nothing is silently missed.
func (s *Server) publish(name string, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		log.Printf("encode %s: %v", name, err)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for ch := range s.subs {
		select {
		case ch <- message{name, data}:
		default:
			delete(s.subs, ch)
			close(ch)
		}
	}
}

// Handler serves /api and, from static, the web page.
func (s *Server) Handler(static http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/cluster", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusOK, s.snapshot())
	})
	mux.HandleFunc("GET /api/events", s.recent)
	mux.HandleFunc("GET /api/stream", s.stream)
	mux.HandleFunc("POST /api/nodes/{id}/{action}", jsonOnly(s.control))
	mux.HandleFunc("PUT /api/kv/{key}", jsonOnly(s.put))
	mux.HandleFunc("GET /api/kv/{key}", s.get)
	mux.HandleFunc("/api/", func(w http.ResponseWriter, r *http.Request) {
		fail(w, http.StatusNotFound, "no such endpoint")
	})
	mux.Handle("/", static)
	return mux
}

// jsonOnly refuses a write without a JSON content type. A page on another origin
// cannot send that header without a CORS preflight, which this server does not
// answer, so it cannot stop nodes from a visitor's browser.
func jsonOnly(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if ct, _, _ := strings.Cut(r.Header.Get("Content-Type"), ";"); ct != "application/json" {
			fail(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
			return
		}
		next(w, r)
	}
}

func (s *Server) snapshot() []cluster.NodeState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.last
}

func (s *Server) recent(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if q := r.URL.Query().Get("limit"); q != "" {
		n, err := strconv.Atoi(q)
		if err != nil || n < 1 || n > 500 {
			fail(w, http.StatusBadRequest, "limit must be between 1 and 500")
			return
		}
		limit = n
	}
	events, err := s.events.Recent(r.Context(), limit)
	if err != nil {
		log.Printf("read events: %v", err)
		fail(w, http.StatusInternalServerError, "could not read the history")
		return
	}
	if events == nil {
		events = []cluster.Event{}
	}
	reply(w, http.StatusOK, events)
}

// stream is Server-Sent Events: one long response the server keeps writing to.
func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	ch := make(chan message, 32)
	s.mu.Lock()
	s.subs[ch] = true
	first, _ := json.Marshal(s.last)
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.subs, ch)
		s.mu.Unlock()
	}()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	rc := http.NewResponseController(w)
	send := func(m message) bool {
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", m.name, m.data); err != nil {
			return false
		}
		return rc.Flush() == nil
	}
	if !send(message{"cluster", first}) {
		return
	}
	for {
		select {
		case <-r.Context().Done():
			return
		case m, ok := <-ch:
			if !ok || !send(m) {
				return
			}
		}
	}
}

func (s *Server) control(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	action := r.PathValue("action")
	if err != nil || s.nodes[id] == "" || (action != "stop" && action != "start") {
		fail(w, http.StatusNotFound, "no such node or action")
		return
	}
	status, body, err := s.call(r.Context(), http.MethodPost, s.nodes[id]+"/"+action, nil)
	if err != nil {
		fail(w, http.StatusBadGateway, fmt.Sprintf("node %d is unreachable", id))
		return
	}
	if status == http.StatusOK {
		s.record(r.Context(), cluster.Event{Kind: action + "_requested", Node: id,
			Message: fmt.Sprintf("you asked node %d to %s", id, action)})
		s.Poll(context.WithoutCancel(r.Context()))
	}
	forward(w, status, body)
}

func (s *Server) put(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Value *string `json:"value"`
	}
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody)).Decode(&in) != nil || in.Value == nil {
		fail(w, http.StatusBadRequest, fmt.Sprintf(`body must be {"value":"..."} of at most %d bytes`, maxBody))
		return
	}
	body, _ := json.Marshal(in)
	key := r.PathValue("key")
	status, out, node, ok := s.askLeader(w, r.Context(), http.MethodPut, key, body)
	if !ok {
		return
	}
	switch status {
	case http.StatusOK:
		s.record(r.Context(), cluster.Event{Kind: "put", Node: node,
			Message: fmt.Sprintf("put %s = %s", short(key), short(*in.Value))})
	case http.StatusGatewayTimeout:
		s.record(r.Context(), cluster.Event{Kind: "put_unconfirmed", Node: node,
			Message: fmt.Sprintf("put %s = %s was not confirmed", short(key), short(*in.Value))})
	}
	forward(w, status, out)
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	status, out, _, ok := s.askLeader(w, r.Context(), http.MethodGet, r.PathValue("key"), nil)
	if ok {
		forward(w, status, out)
	}
}

// askLeader sends a key request to the leader from the last poll. If that node
// says someone else leads, it asks them once. ok is false when a reply has
// already been written.
func (s *Server) askLeader(w http.ResponseWriter, ctx context.Context, method, key string, body []byte) (status int, out []byte, node uint64, ok bool) {
	var term uint64
	for _, st := range s.snapshot() {
		if st.Up() && st.Role == "leader" && st.Term >= term {
			node, term = st.ID, st.Term
		}
	}
	for attempt := 0; ; attempt++ {
		if s.nodes[node] == "" {
			fail(w, http.StatusServiceUnavailable, "there is no leader right now")
			return 0, nil, 0, false
		}
		status, out, err := s.call(ctx, method, s.nodes[node]+"/kv?key="+url.QueryEscape(key), body)
		if err != nil {
			// The request may have arrived, so this is not a clean failure.
			fail(w, http.StatusBadGateway, fmt.Sprintf("lost contact with node %d; the outcome is unknown", node))
			return 0, nil, 0, false
		}
		var hint struct{ Leader uint64 }
		if status != http.StatusConflict || attempt > 0 || json.Unmarshal(out, &hint) != nil {
			return status, out, node, true
		}
		node = hint.Leader
	}
}

func (s *Server) call(ctx context.Context, method, target string, body []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	res, err := s.calls.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer res.Body.Close()
	out, err := io.ReadAll(io.LimitReader(res.Body, maxReply))
	return res.StatusCode, out, err
}

// short keeps a history line readable and never cuts a character in half.
func short(s string) string {
	const max = 40
	if utf8.RuneCountInString(s) <= max {
		return s
	}
	return string([]rune(s)[:max]) + "..."
}

func forward(w http.ResponseWriter, status int, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	w.Write(body)
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body)
}

func fail(w http.ResponseWriter, status int, message string) {
	reply(w, status, map[string]string{"error": message})
}
