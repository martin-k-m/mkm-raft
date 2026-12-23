// Package store keeps the event history.
package store

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/martin-k-m/quorum/dashboard/internal/cluster"
)

// Store appends events and reads them back, newest first.
type Store interface {
	Append(ctx context.Context, e cluster.Event) (cluster.Event, error)
	Recent(ctx context.Context, limit int) ([]cluster.Event, error)
}

// Memory is a Store that forgets on exit. Tests use it.
type Memory struct {
	mu     sync.Mutex
	events []cluster.Event
}

// Append gives the event an id and a time and keeps it.
func (m *Memory) Append(_ context.Context, e cluster.Event) (cluster.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e.ID, e.At = int64(len(m.events)+1), time.Now()
	m.events = append(m.events, e)
	return e, nil
}

// Recent returns up to limit events, newest first.
func (m *Memory) Recent(_ context.Context, limit int) ([]cluster.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := slices.Clone(m.events[max(0, len(m.events)-limit):])
	slices.Reverse(out)
	return out, nil
}
