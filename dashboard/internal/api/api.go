// Package api is the dashboard's REST API and live stream. It holds no cluster
// state of its own beyond the last poll.
package api

import (
	"context"
	"net/http"

	"github.com/martin-k-m/quorum/dashboard/internal/store"
)

// Server polls the node agents and serves what it sees.
type Server struct{}

// New takes each node's id and the base URL of its agent.
func New(nodes map[uint64]string, st store.Store) *Server { return &Server{} }

// Poll asks every node once, records what changed and tells the listeners.
func (s *Server) Poll(ctx context.Context) {}

// Handler serves /api and, from static, the web page.
func (s *Server) Handler(static http.Handler) http.Handler { return http.NotFoundHandler() }
