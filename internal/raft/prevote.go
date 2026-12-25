package raft

import "slices"

// Pre-vote and check-quorum (Raft dissertation §9.6 and §6.2). Neither is needed
// for safety. They decide who gets to disturb the cluster, and they only work as
// a pair; see docs/DECISIONS.md §10.
//
// Pre-vote: a node that times out first asks the voters whether they would vote
// for it, and starts an election only if a majority says yes. Asking changes no
// term, so a node that cannot win, or cannot hear the answers, disturbs nobody.
//
// Check-quorum: a leader that has not heard from a majority for an election
// timeout stops leading. Otherwise a leader that can send and not receive would
// keep every other node quiet for ever.

// preCampaign runs when the election timer fires.
func (n *Node) preCampaign() {
	if !n.mayCampaign() {
		n.resetElectionTimeout()
		return
	}
	n.role = PreCandidate
	n.lead = None
	n.votes = map[uint64]bool{n.id: true}
	n.resetElectionTimeout()
	if n.config.HasQuorum(func(id uint64) bool { return n.votes[id] }) {
		n.campaign()
		return
	}
	for _, id := range n.config.All() {
		if id != n.id {
			n.send(Message{
				Type: MsgPreVote, To: id, Term: n.term + 1,
				LogIndex: n.log.lastIndex(), LogTerm: n.log.lastTerm(),
			})
		}
	}
}

// hearsLeader reports whether this node leads, or has heard from the leader
// within the shortest election timeout.
func (n *Node) hearsLeader() bool {
	return n.role == Leader || n.lead != None && n.elapsed < n.baseElection
}

// stepPreVote promises nothing: the vote itself is asked for again.
func (n *Node) stepPreVote(m Message) {
	if m.Term > n.term && !n.hearsLeader() && n.log.upToDate(m.LogIndex, m.LogTerm) {
		n.send(Message{Type: MsgPreVoteResp, To: m.From, Term: m.Term})
		return
	}
	// With our own term, so that a node that is behind catches up and can win later.
	n.send(Message{Type: MsgPreVoteResp, To: m.From, Term: n.term, Reject: true})
}

// tellAgain answers a pre-vote from a node that is no longer a member with what it
// is missing. It would not ask if it knew that it was removed, and tellRemoved says
// so only once. The append is an ordinary one, and what the node answers counts
// toward nothing. It is sent only when the change has committed, and not to a node
// in a newer term: that one would refuse it, and the refusal deposes the leader.
func (n *Node) tellAgain(m Message) {
	if m.Type != MsgPreVote || n.role != Leader || m.Term > n.term+1 ||
		n.ConfChangeInFlight() || slices.Contains(n.config.Replicas(), m.From) {
		return
	}
	n.sendAppend(m.From)
}

func (n *Node) stepPreVoteResp(m Message) {
	if n.role != PreCandidate || m.Reject || m.Term != n.term+1 {
		return
	}
	n.votes[m.From] = true
	if n.config.HasQuorum(func(id uint64) bool { return n.votes[id] }) {
		n.campaign()
	}
}

// movesTerm reports whether m tells that its sender is in m.Term. A pre-vote and
// a yes to one only name a term that somebody might move to.
func (m Message) movesTerm() bool {
	return m.Type != MsgPreVote && (m.Type != MsgPreVoteResp || m.Reject)
}

// tickQuorum makes a leader step down if no majority has answered it since the
// last check, one election timeout ago. It reports whether the node still leads.
func (n *Node) tickQuorum() bool {
	n.sinceCheck++
	if n.sinceCheck < n.baseElection {
		return true
	}
	if !n.config.HasQuorum(func(id uint64) bool { return id == n.id || n.heard[id] }) {
		n.becomeFollower(n.term, None)
		return false
	}
	n.sinceCheck = 0
	clear(n.heard)
	return true
}
