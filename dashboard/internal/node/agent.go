// Package node runs one quorum server inside a process that stays up when the
// server is stopped, so that the dashboard can stop and start it over HTTP.
package node

import (
	"errors"
	"net/http"
	"time"

	"github.com/martin-k-m/quorum/dashboard/internal/cluster"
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

// Agent owns one server and can start and stop it.
type Agent struct{}

func New(cfg server.Config, opTimeout time.Duration) *Agent { return &Agent{} }

func (a *Agent) Start() error                   { return nil }
func (a *Agent) Stop()                          {}
func (a *Agent) State() cluster.NodeState       { return cluster.NodeState{} }
func (a *Agent) Put(key, value string) error    { return nil }
func (a *Agent) Get(key string) (string, bool, error) { return "", false, nil }
func (a *Agent) Handler() http.Handler          { return http.NotFoundHandler() }
