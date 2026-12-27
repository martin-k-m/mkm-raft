package server

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/martin-k-m/quorum/internal/fsm"
)

var sweepWrites = flag.String("quorum.sweep", "10500,25500,50500,100500", "write counts for TestMeasureCompactionSweep")

// TestMeasureCompactionSweep is the data behind docs/img/compaction.svg: how
// the disk use and the restart load grow with history, with and without
// compaction. bench/compaction.py runs it and draws the result.
//
// "Load" is New alone, the median of five: read the snapshot and the log and
// rebuild the node. It leaves out the election and the re-apply that follow,
// which compaction does not change much.
func TestMeasureCompactionSweep(t *testing.T) {
	requireMeasure(t)

	const valueBytes, distinctKeys, writers = 256, 200, 64
	value := make([]byte, valueBytes)

	for _, field := range strings.Split(*sweepWrites, ",") {
		writes, err := strconv.Atoi(field)
		if err != nil {
			t.Fatalf("-quorum.sweep: %v", err)
		}
		for _, threshold := range []uint64{0, 1000} {
			dir := t.TempDir()
			ids := []uint64{1}
			addrs := map[uint64]string{1: "127.0.0.1:19991"}
			srv := startNode(t, 1, ids, addrs, dir, threshold)
			awaitLeader(t, []*Server{srv}, 10*time.Second)

			// Many writers at once, so the writes batch and this takes minutes
			// rather than hours. The log is the same either way.
			var wg sync.WaitGroup
			for w := range writers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := w; i < writes; i += writers {
						key := []byte(fmt.Sprintf("k%d", i%distinctKeys))
						if ok, _, err := srv.Propose(fsm.EncodePut(key, value)); err != nil || !ok {
							t.Errorf("Propose %d: ok=%v err=%v", i, ok, err)
							return
						}
					}
				}()
			}
			wg.Wait()
			srv.Stop()

			size := func(name string) int64 {
				info, err := os.Stat(filepath.Join(dir, name))
				if err != nil {
					return 0 // no snapshot was ever taken
				}
				return info.Size()
			}
			// A start drops the padding between writes, so the sizes are taken before
			// the first one, and every start gets the log as the writes left it.
			logBytes, snapBytes := size("node-1.log"), size("node-1.log.snap")
			written, err := os.ReadFile(filepath.Join(dir, "node-1.log"))
			if err != nil {
				t.Fatal(err)
			}
			var loads []time.Duration
			for range 5 {
				if err := os.WriteFile(filepath.Join(dir, "node-1.log"), written, 0o600); err != nil {
					t.Fatal(err)
				}
				start := time.Now()
				reopened, err := New(Config{
					ID: 1, Peers: ids, Addrs: addrs, DataDir: dir,
					ElectionTick: 10, HeartbeatTick: 2, TickInterval: 10 * time.Millisecond,
					SnapshotThreshold: threshold,
				})
				if err != nil {
					t.Fatalf("reopen: %v", err)
				}
				loads = append(loads, time.Since(start))
				reopened.Stop()
			}
			slices.Sort(loads)
			fmt.Printf("sweep,%d,%d,%d,%d,%.2f\n", writes, threshold,
				logBytes, snapBytes, float64(loads[2].Microseconds())/1000)
		}
	}
}
