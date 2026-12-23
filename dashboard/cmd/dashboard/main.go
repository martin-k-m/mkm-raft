// Command dashboard serves the web page and the API, polling the nodes and
// keeping the history in Postgres. Configuration comes from the environment:
//
//	NODES         1=http://node1:8001,2=http://node2:8001,3=http://node3:8001
//	DATABASE_URL  postgres://user:password@host:5432/db
//	ADDR          listen address, default :8080
//	WEB_DIR       the built web page, default web/dist
package main

import (
	"cmp"
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/martin-k-m/quorum/dashboard/internal/api"
	"github.com/martin-k-m/quorum/dashboard/internal/store"
)

func main() {
	nodes := map[uint64]string{}
	for _, part := range strings.Split(os.Getenv("NODES"), ",") {
		k, base, ok := strings.Cut(part, "=")
		id, err := strconv.ParseUint(k, 10, 64)
		if !ok || err != nil {
			log.Fatalf("bad NODES entry %q: want id=http://host:port", part)
		}
		nodes[id] = base
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := store.OpenPostgres(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatalf("database: %v", err)
	}
	defer db.Close()

	dash := api.New(nodes, db)
	go dash.Run(ctx, 250*time.Millisecond)

	static := http.FileServer(http.Dir(cmp.Or(os.Getenv("WEB_DIR"), "web/dist")))
	srv := &http.Server{
		Addr:              cmp.Or(os.Getenv("ADDR"), ":8080"),
		Handler:           dash.Handler(static),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := srv.ListenAndServe(); err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()
	log.Printf("dashboard on %s", srv.Addr)
	<-ctx.Done()
	srv.Close()
}
