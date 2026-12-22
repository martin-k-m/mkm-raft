// Package store keeps the event history.
package store

import (
	"context"

	"github.com/martin-k-m/quorum/dashboard/internal/cluster"
)

// Store appends events and reads them back, newest first.
type Store interface {
	Append(ctx context.Context, e cluster.Event) (cluster.Event, error)
	Recent(ctx context.Context, limit int) ([]cluster.Event, error)
}

// Memory is a Store that forgets on exit. Tests use it.
type Memory struct{}

func (m *Memory) Append(ctx context.Context, e cluster.Event) (cluster.Event, error) { return e, nil }
func (m *Memory) Recent(ctx context.Context, limit int) ([]cluster.Event, error)    { return nil, nil }
