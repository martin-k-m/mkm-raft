package cluster

import (
	"fmt"
	"slices"
)

// Tracker turns successive polls of the cluster into events. It only sees what a
// poll sees: anything that starts and ends between two polls, such as a brief
// candidate, leaves no event of its own. A new term still shows that an election
// happened.
type Tracker struct {
	started bool
	up      map[uint64]bool
	term    uint64 // highest term seen on any node
	leader  uint64 // last leader announced; 0 before there is one
	leadAt  uint64 // the term it led in
	lost    bool   // that leader is not currently visible
}

// Observe compares this poll with what came before and returns what changed. The
// first poll is the starting point and reports nothing.
func (t *Tracker) Observe(states []NodeState) []Event {
	states = slices.Clone(states)
	slices.SortFunc(states, func(a, b NodeState) int { return int(a.ID) - int(b.ID) })

	var events []Event
	if t.up == nil {
		t.up = map[uint64]bool{}
	}
	var term uint64
	var leader NodeState
	for _, s := range states {
		was := t.up[s.ID]
		t.up[s.ID] = s.Up()
		switch {
		case was && !s.Up():
			how := "was stopped"
			if !s.Reachable {
				how = "is unreachable"
			}
			events = append(events, Event{Kind: "node_down", Node: s.ID, Message: fmt.Sprintf("node %d %s", s.ID, how)})
		case !was && s.Up():
			events = append(events, Event{Kind: "node_up", Node: s.ID, Message: fmt.Sprintf("node %d is up", s.ID)})
		}
		if !s.Up() {
			continue
		}
		term = max(term, s.Term)
		// A cut-off leader calls itself leader until it steps down, so two nodes
		// can claim it for a moment. They are in different terms; the higher wins.
		if s.Role == "leader" && s.Term >= leader.Term {
			leader = s
		}
	}

	if term > t.term {
		events = append(events, Event{Kind: "term", Term: term,
			Message: fmt.Sprintf("term %d to %d: there was an election", t.term, term)})
		t.term = term
	}

	switch {
	case leader.ID == 0:
		if t.leader != 0 && !t.lost {
			t.lost = true
			events = append(events, Event{Kind: "leader_lost", Node: t.leader, Term: t.leadAt,
				Message: fmt.Sprintf("leader node %d is gone", t.leader)})
		}
	case leader.ID != t.leader || leader.Term != t.leadAt:
		// A leader older than the one already announced is a stale claim.
		if leader.Term >= t.leadAt {
			events = append(events, Event{Kind: "leader_elected", Node: leader.ID, Term: leader.Term,
				Message: fmt.Sprintf("node %d leads term %d", leader.ID, leader.Term)})
			t.leader, t.leadAt, t.lost = leader.ID, leader.Term, false
		}
	case t.lost:
		t.lost = false
		events = append(events, Event{Kind: "leader_back", Node: leader.ID, Term: leader.Term,
			Message: fmt.Sprintf("node %d still leads term %d", leader.ID, leader.Term)})
	}

	if !t.started {
		t.started = true
		return nil
	}
	return events
}
