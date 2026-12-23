package store

import (
	"context"
	"os"
	"testing"

	"github.com/martin-k-m/quorum/dashboard/internal/cluster"
)

func exercise(t *testing.T, s Store) {
	t.Helper()
	ctx := context.Background()
	first, err := s.Append(ctx, cluster.Event{Kind: "term", Term: 7, Message: "first"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.Append(ctx, cluster.Event{Kind: "node_down", Node: 2, Message: "it's down"})
	if err != nil {
		t.Fatal(err)
	}
	if first.ID == 0 || second.ID <= first.ID || first.At.IsZero() {
		t.Fatalf("ids and times not assigned: %+v %+v", first, second)
	}
	got, err := s.Recent(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].ID != second.ID || got[1].ID != first.ID {
		t.Fatalf("recent = %+v, want newest first", got)
	}
	if got[0].Node != 2 || got[0].Message != "it's down" || got[1].Term != 7 {
		t.Fatalf("fields did not survive: %+v", got)
	}
	if one, err := s.Recent(ctx, 1); err != nil || len(one) != 1 {
		t.Fatalf("limit 1 = %d events, %v", len(one), err)
	}
}

func TestMemory(t *testing.T) { exercise(t, &Memory{}) }

func TestPostgres(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL to run the Postgres test")
	}
	p, err := OpenPostgres(context.Background(), url)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	exercise(t, p)
}
