package store

import (
	"context"
	"errors"

	"github.com/martin-k-m/quorum/dashboard/internal/cluster"
)

// Postgres is the Store the running dashboard uses.
type Postgres struct{}

func OpenPostgres(ctx context.Context, url string) (*Postgres, error) {
	return nil, errors.New("not written yet")
}

func (p *Postgres) Close() {}
func (p *Postgres) Append(ctx context.Context, e cluster.Event) (cluster.Event, error) {
	return e, nil
}
func (p *Postgres) Recent(ctx context.Context, limit int) ([]cluster.Event, error) { return nil, nil }
