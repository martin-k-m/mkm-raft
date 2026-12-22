// Command dashnode runs one quorum node with an HTTP interface the dashboard
// uses to watch, stop and start it.
//
//	dashnode -id 1 -peers 1=node1:9001,2=node2:9001,3=node3:9001 -data /data
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/martin-k-m/quorum/dashboard/internal/node"
	"github.com/martin-k-m/quorum/internal/server"
)

func main() {
	id := flag.Uint64("id", 0, "this node's id")
	peers := flag.String("peers", "", "every node's Raft address: 1=host:port,2=host:port,...")
	data := flag.String("data", "/data", "directory for the log")
	listen := flag.String("http", ":8001", "address of the HTTP interface")
	flag.Parse()

	addrs := map[uint64]string{}
	var ids []uint64
	for _, part := range strings.Split(*peers, ",") {
		k, addr, ok := strings.Cut(part, "=")
		n, err := strconv.ParseUint(k, 10, 64)
		if !ok || err != nil {
			log.Fatalf("bad -peers entry %q: want id=host:port", part)
		}
		addrs[n] = addr
		ids = append(ids, n)
	}

	// An election takes 1 to 2 seconds of silence, slow enough to watch.
	agent := node.New(server.Config{
		ID: *id, Peers: ids, Addrs: addrs, DataDir: *data,
		ElectionTick: 10, HeartbeatTick: 2, TickInterval: 100 * time.Millisecond,
		SnapshotThreshold: 1000,
	}, 3*time.Second)
	if err := agent.Start(); err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	srv := &http.Server{Addr: *listen, Handler: agent.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()
	<-ctx.Done()
	srv.Close()
	agent.Stop()
}
