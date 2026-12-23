package cluster

import (
	"reflect"
	"testing"
)

func up(id uint64, role string, term uint64) NodeState {
	return NodeState{ID: id, Reachable: true, Running: true, Role: role, Term: term}
}

func stopped(id uint64) NodeState { return NodeState{ID: id, Reachable: true} }

func gone(id uint64) NodeState { return NodeState{ID: id} }

// kinds is "kind:node:term" per event, which is all these tests care about.
func kinds(events []Event) []Event {
	out := []Event{}
	for _, e := range events {
		out = append(out, Event{Kind: e.Kind, Node: e.Node, Term: e.Term})
	}
	return out
}

func check(t *testing.T, tr *Tracker, states []NodeState, want ...Event) {
	t.Helper()
	if want == nil {
		want = []Event{}
	}
	if got := kinds(tr.Observe(states)); !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %+v, want %+v", got, want)
	}
}

func TestFirstPollIsTheBaseline(t *testing.T) {
	var tr Tracker
	check(t, &tr, []NodeState{up(1, "leader", 2), up(2, "follower", 2)})
	check(t, &tr, []NodeState{up(1, "leader", 2), up(2, "follower", 2)})
}

func TestFirstElectionIsReported(t *testing.T) {
	var tr Tracker
	check(t, &tr, []NodeState{up(1, "follower", 0), up(2, "follower", 0)})
	check(t, &tr, []NodeState{up(1, "leader", 1), up(2, "follower", 1)},
		Event{Kind: "term", Term: 1},
		Event{Kind: "leader_elected", Node: 1, Term: 1})
}

func TestStoppingTheLeader(t *testing.T) {
	var tr Tracker
	check(t, &tr, []NodeState{up(1, "leader", 1), up(2, "follower", 1), up(3, "follower", 1)})

	check(t, &tr, []NodeState{stopped(1), up(2, "follower", 1), up(3, "follower", 1)},
		Event{Kind: "node_down", Node: 1},
		Event{Kind: "leader_lost", Node: 1, Term: 1})

	check(t, &tr, []NodeState{stopped(1), up(2, "follower", 2), up(3, "leader", 2)},
		Event{Kind: "term", Term: 2},
		Event{Kind: "leader_elected", Node: 3, Term: 2})

	check(t, &tr, []NodeState{up(1, "follower", 2), up(2, "follower", 2), up(3, "leader", 2)},
		Event{Kind: "node_up", Node: 1})
}

func TestAnUnreachableNodeIsDown(t *testing.T) {
	var tr Tracker
	check(t, &tr, []NodeState{up(1, "leader", 1), up(2, "follower", 1)})
	check(t, &tr, []NodeState{up(1, "leader", 1), gone(2)},
		Event{Kind: "node_down", Node: 2})
}

// One missed poll of a healthy leader is not an election.
func TestTheSameLeaderComingBackIsNotAnElection(t *testing.T) {
	var tr Tracker
	check(t, &tr, []NodeState{up(1, "leader", 1), up(2, "follower", 1)})
	check(t, &tr, []NodeState{gone(1), up(2, "follower", 1)},
		Event{Kind: "node_down", Node: 1},
		Event{Kind: "leader_lost", Node: 1, Term: 1})
	check(t, &tr, []NodeState{up(1, "leader", 1), up(2, "follower", 1)},
		Event{Kind: "node_up", Node: 1},
		Event{Kind: "leader_back", Node: 1, Term: 1})
}

// Without check-quorum an old leader can keep calling itself leader. The higher
// term is the real one.
func TestTwoNodesClaimingLeaderPicksTheHigherTerm(t *testing.T) {
	var tr Tracker
	check(t, &tr, []NodeState{up(1, "follower", 1), up(2, "follower", 1)})
	check(t, &tr, []NodeState{up(1, "leader", 1), up(2, "leader", 2)},
		Event{Kind: "term", Term: 2},
		Event{Kind: "leader_elected", Node: 2, Term: 2})
}
