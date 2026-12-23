// Package node runs one quorum server inside a process that stays up when the
// server is stopped, so that the dashboard can stop and start it over HTTP.
//
// It uses only the server's public methods. Nothing in the consensus code knows
// it is being watched.
package node

import (
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/martin-k-m/quorum/dashboard/internal/cluster"
	"github.com/martin-k-m/quorum/internal/fsm"
	"github.com/martin-k-m/quorum/internal/raft"
	"github.com/martin-k-m/quorum/internal/server"
)

var (
	// ErrStopped means the node's server is not running.
	ErrStopped = errors.New("node is stopped")
	// ErrUnconfirmed means a command was not confirmed. It may still commit
	// later, so the caller must not assume it failed.
	ErrUnconfirmed = errors.New("not confirmed: no majority answered, the command may or may not have taken effect")
)

// NotLeaderError says who to ask instead. Leader is 0 when nobody is known.
type NotLeaderError struct{ Leader uint64 }

func (e *NotLeaderError) Error() string { return "not the leader" }

// Agent owns one server and can start and stop it. Stopping closes the server
// and its log file; starting opens them again, so the node recovers from disk.
type Agent struct {
	cfg     server.Config
	timeout time.Duration

	mu  sync.Mutex
	srv *server.Server // nil while stopped
}

// New prepares an agent. opTimeout bounds each put and get.
func New(cfg server.Config, opTimeout time.Duration) *Agent {
	return &Agent{cfg: cfg, timeout: opTimeout}
}

// Start starts the server. Starting a running node does nothing.
func (a *Agent) Start() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.srv != nil {
		return nil
	}
	srv, err := server.New(a.cfg)
	if err != nil {
		return err
	}
	if err := srv.Serve(); err != nil {
		srv.Stop()
		return err
	}
	a.srv = srv
	return nil
}

// Stop stops the server. Stopping a stopped node does nothing.
func (a *Agent) Stop() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.srv != nil {
		a.srv.Stop()
		a.srv = nil
	}
}

func (a *Agent) running() *server.Server {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.srv
}

// State reports what this node currently believes.
func (a *Agent) State() cluster.NodeState {
	state := cluster.NodeState{ID: a.cfg.ID, Reachable: true}
	srv := a.running()
	if srv == nil {
		return state
	}
	st := srv.Status()
	state.Running = true
	state.Role = st.Role.String()
	state.Term, state.Leader = st.Term, st.Leader
	state.LastIndex, state.Committed, state.Applied = st.LastIndex, st.Committed, st.Applied
	if st.Role == raft.Leader {
		state.Progress = st.Progress
	}
	return state
}

type result struct {
	applied bool
	value   []byte
	found   bool
	leader  uint64
	err     error
}

// call runs one server operation, giving up after the timeout. The server has no
// timeout of its own: without a majority the call blocks until there is one, so
// the goroutine stays behind until then or until the node stops.
func (a *Agent) call(op func(*server.Server) result) (result, error) {
	srv := a.running()
	if srv == nil {
		return result{}, ErrStopped
	}
	if st := srv.Status(); st.Role != raft.Leader {
		return result{}, &NotLeaderError{st.Leader}
	}
	done := make(chan result, 1)
	go func() { done <- op(srv) }()
	select {
	case r := <-done:
		return r, nil
	case <-time.After(a.timeout):
		return result{}, ErrUnconfirmed
	}
}

// Put writes a key through the replicated log.
func (a *Agent) Put(key, value string) error {
	r, err := a.call(func(s *server.Server) result {
		ok, leader, err := s.Propose(fsm.EncodePut([]byte(key), []byte(value)))
		return result{applied: ok, leader: leader, err: err}
	})
	switch {
	case err != nil:
		return err
	case r.err != nil:
		return ErrUnconfirmed
	case !r.applied:
		return &NotLeaderError{r.leader}
	}
	return nil
}

// Get reads a key. It is linearizable, so it too needs a majority: the server
// commits an empty log entry before it answers.
func (a *Agent) Get(key string) (value string, found bool, err error) {
	r, err := a.call(func(s *server.Server) result {
		v, found, leader, err := s.Get([]byte(key))
		return result{value: v, found: found, leader: leader, err: err}
	})
	switch {
	case err != nil:
		return "", false, err
	case r.err != nil && r.leader != raft.None:
		return "", false, &NotLeaderError{r.leader}
	case r.err != nil:
		return "", false, ErrUnconfirmed
	}
	return string(r.value), r.found, nil
}

// Handler is the agent's HTTP interface, for the dashboard only. It has no
// authentication: it must stay on a private network.
func (a *Agent) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusOK, a.State())
	})
	mux.HandleFunc("POST /stop", func(w http.ResponseWriter, _ *http.Request) {
		a.Stop()
		reply(w, http.StatusOK, a.State())
	})
	mux.HandleFunc("POST /start", func(w http.ResponseWriter, _ *http.Request) {
		if err := a.Start(); err != nil {
			fail(w, err)
			return
		}
		reply(w, http.StatusOK, a.State())
	})
	mux.HandleFunc("PUT /kv", func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("key")
		var body struct{ Value *string }
		switch {
		case key == "":
			reply(w, http.StatusBadRequest, map[string]any{"error": "key is required"})
		case json.NewDecoder(r.Body).Decode(&body) != nil || body.Value == nil:
			reply(w, http.StatusBadRequest, map[string]any{"error": `body must be {"value":"..."}`})
		default:
			if err := a.Put(key, *body.Value); err != nil {
				fail(w, err)
				return
			}
			reply(w, http.StatusOK, map[string]any{"ok": true, "node": a.cfg.ID})
		}
	})
	mux.HandleFunc("GET /kv", func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("key")
		if key == "" {
			reply(w, http.StatusBadRequest, map[string]any{"error": "key is required"})
			return
		}
		value, found, err := a.Get(key)
		if err != nil {
			fail(w, err)
			return
		}
		reply(w, http.StatusOK, map[string]any{"found": found, "value": value, "node": a.cfg.ID})
	})
	return mux
}

func fail(w http.ResponseWriter, err error) {
	var notLeader *NotLeaderError
	switch {
	case errors.As(err, &notLeader):
		reply(w, http.StatusConflict, map[string]any{"error": err.Error(), "leader": notLeader.Leader})
	case errors.Is(err, ErrStopped):
		reply(w, http.StatusServiceUnavailable, map[string]any{"error": err.Error()})
	case errors.Is(err, ErrUnconfirmed):
		reply(w, http.StatusGatewayTimeout, map[string]any{"error": err.Error()})
	default:
		reply(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
	}
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body)
}
