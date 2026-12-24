package testsim

import (
	"flag"
	"testing"
)

var measure = flag.Bool("quorum.measure", false, "run the measurements")

// TestMeasureElectionsUnderLoss reports how often a cluster that loses messages at
// random changes leader, and for how long no node leads. Everything is simulated
// and seeded, so the numbers are the same on every machine. An election timeout is
// 10 to 19 ticks and a heartbeat comes every 3.
func TestMeasureElectionsUnderLoss(t *testing.T) {
	if !*measure {
		t.Skip("skipping: pass -quorum.measure")
	}
	const seeds, ticks = 20, 5000
	for _, nodes := range []int{3, 5} {
		for _, drop := range []float64{0, 0.05, 0.1, 0.2, 0.3, 0.4, 0.5} {
			without, terms := 0, uint64(0)
			for seed := range int64(seeds) {
				net := New(seed, 10, 3, []uint64{1, 2, 3, 4, 5}[:nodes]...)
				net.DropRate, net.MaxDelay = drop, 2
				net.Run(200)
				before := newestTerm(net)
				for range ticks {
					net.Run(1)
					if len(net.Leaders()) == 0 {
						without++
					}
				}
				terms += newestTerm(net) - before
			}
			t.Logf("nodes=%d loss=%.0f%%: no leader %.2f%% of the time, %.2f new terms per 1000 ticks",
				nodes, 100*drop, 100*float64(without)/(seeds*ticks), 1000*float64(terms)/(seeds*ticks))
		}
	}
}

func newestTerm(net *Network) (newest uint64) {
	for _, n := range net.Nodes {
		newest = max(newest, n.Term())
	}
	return newest
}
