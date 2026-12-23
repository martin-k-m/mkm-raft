package server

import (
	"fmt"
	"testing"
)

// soakTally is the soak's scoreboard. It exists so the summary line can say how
// many schedules were actually checked, not how many were asked for.
//
// The soak runs each seed as a subtest. A subtest that stops early (a port
// already in use, no leader elected, no operations recorded) ends only itself;
// the parent test carries on to the next seed. If the summary printed the
// requested count and counted violations only inside the checked schedules, a
// run in which one schedule never started would still read "200 schedules, 0
// violations". The run would fail, but the line would be wrong. Counting what
// completed makes the line say what was checked.
type soakTally struct {
	requested  int
	completed  int
	ops        int
	violations int
}

// incomplete is the number of requested schedules that never reached the checker.
func (s soakTally) incomplete() int { return s.requested - s.completed }

// summary is the one-line result. It names the incomplete schedules when there
// are any, and never claims "0 violations" for schedules that were not checked.
func (s soakTally) summary(firstSeed, lastSeed int64) string {
	line := fmt.Sprintf("soak: %d of %d randomized schedules checked (seeds %d-%d, alternating 3 and 5 nodes), %d total operations, %d linearizability violations found",
		s.completed, s.requested, firstSeed, lastSeed, s.ops, s.violations)
	if n := s.incomplete(); n > 0 {
		line += fmt.Sprintf("; %d schedule(s) did not complete and were NOT checked", n)
	}
	return line
}

func TestSoakTallyCountsOnlyCheckedSchedules(t *testing.T) {
	all := soakTally{requested: 200, completed: 200, ops: 47974}
	if all.incomplete() != 0 {
		t.Fatalf("a run where every schedule completed reports %d incomplete", all.incomplete())
	}
	want := "soak: 200 of 200 randomized schedules checked (seeds 70000-70199, alternating 3 and 5 nodes), 47974 total operations, 0 linearizability violations found"
	if got := all.summary(70000, 70199); got != want {
		t.Fatalf("summary = %q, want %q", got, want)
	}

	// The case from the laptop: seed 70083 could not bind its port and ended its
	// own subtest. 199 schedules were checked, none had a violation.
	short := soakTally{requested: 200, completed: 199, ops: 47866}
	if short.incomplete() != 1 {
		t.Fatalf("incomplete = %d, want 1", short.incomplete())
	}
	got := short.summary(70000, 70199)
	wantShort := "soak: 199 of 200 randomized schedules checked (seeds 70000-70199, alternating 3 and 5 nodes), 47866 total operations, 0 linearizability violations found; 1 schedule(s) did not complete and were NOT checked"
	if got != wantShort {
		t.Fatalf("summary = %q, want %q", got, wantShort)
	}
}
