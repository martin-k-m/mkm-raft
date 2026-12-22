package store

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/martin-k-m/quorum/dashboard/internal/cluster"
)

// The primary key index is what makes "newest first" cheap.
const schema = `
CREATE TABLE IF NOT EXISTS events (
	id      bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	at      timestamptz NOT NULL DEFAULT now(),
	kind    text        NOT NULL,
	node    bigint      NOT NULL DEFAULT 0,
	term    bigint      NOT NULL DEFAULT 0,
	message text        NOT NULL
)`

// Postgres is the Store the running dashboard uses.
type Postgres struct{ pool *pgxpool.Pool }

// OpenPostgres connects and creates the table if it is not there.
func OpenPostgres(ctx context.Context, url string) (*Postgres, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	if _, err := pool.Exec(ctx, schema); err != nil {
		pool.Close()
		return nil, err
	}
	return &Postgres{pool}, nil
}

// Close releases the connections.
func (p *Postgres) Close() { p.pool.Close() }

// Append inserts the event; the database assigns the id and the time.
func (p *Postgres) Append(ctx context.Context, e cluster.Event) (cluster.Event, error) {
	err := p.pool.QueryRow(ctx,
		`INSERT INTO events (kind, node, term, message) VALUES ($1, $2, $3, $4) RETURNING id, at`,
		e.Kind, int64(e.Node), int64(e.Term), e.Message,
	).Scan(&e.ID, &e.At)
	return e, err
}

// Recent returns up to limit events, newest first.
func (p *Postgres) Recent(ctx context.Context, limit int) ([]cluster.Event, error) {
	rows, err := p.pool.Query(ctx,
		`SELECT id, at, kind, node, term, message FROM events ORDER BY id DESC LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (cluster.Event, error) {
		var e cluster.Event
		var node, term int64
		err := row.Scan(&e.ID, &e.At, &e.Kind, &node, &term, &e.Message)
		e.Node, e.Term = uint64(node), uint64(term)
		return e, err
	})
}
