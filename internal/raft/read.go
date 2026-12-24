package raft

// Linearizable reads without a log entry (Raft dissertation §6.4, ReadIndex).
//
// The leader notes how far its log is committed, then asks every voter "am I
// still your leader?". Once a majority says yes, no newer leader had been
// elected when it asked, so nothing newer than that index had been committed.
// The read is answered from the state machine once it has applied that far.
//
// Nothing is written and no clock is involved. One round answers every read
// that was waiting when it was sent, and a read that arrives while a round is
// out waits for the next one, because an answer to a question asked before the
// read began proves nothing about it.

// RequestRead registers a read. It may be answered once ReadConfirmed reaches
// round and the entry at index has been applied, if this node has led the same
// term all along. ok is false when this node does not lead.
func (n *Node) RequestRead() (round, index uint64, ok bool) {
	if n.role != Leader {
		return 0, 0, false
	}
	// A new leader may not know yet that entries from earlier terms committed.
	// They all come before the entry it opened its own term with.
	index = max(n.log.committed, n.termStart)
	if n.readConfirmed < n.readSent {
		n.readWanted = true
		return n.readSent + 1, index, true
	}
	n.startReadRound()
	return n.readSent, index, true
}

// ReadConfirmed is the newest round that a majority has answered.
func (n *Node) ReadConfirmed() uint64 { return n.readConfirmed }

func (n *Node) startReadRound() {
	n.readWanted = false
	n.readSent++
	n.sendReadRound()
}

func (n *Node) sendReadRound() {
	for _, id := range n.config.All() {
		if id != n.id {
			n.send(Message{Type: MsgRead, To: id, Term: n.term, Read: n.readSent})
		}
	}
	n.maybeConfirmRead() // this node may be a majority on its own
}

// resendReadRound runs on every heartbeat, in case the first one was lost or the
// voters have changed since.
func (n *Node) resendReadRound() {
	if n.readConfirmed < n.readSent {
		n.sendReadRound()
	}
}

func (n *Node) maybeConfirmRead() {
	if n.readConfirmed == n.readSent ||
		!n.config.HasQuorum(func(id uint64) bool { return id == n.id || n.readAck[id] == n.readSent }) {
		return
	}
	n.readConfirmed = n.readSent
	if n.readWanted {
		n.startReadRound()
	}
}

// stepRead is the follower side. The answer is a promise about this moment: the
// node has not moved to a newer term, so it has not voted for a newer leader.
func (n *Node) stepRead(m Message) {
	if m.Term < n.term {
		n.send(Message{Type: MsgReadResp, To: m.From, Term: n.term, Reject: true})
		return
	}
	n.role = Follower
	n.lead = m.From
	n.resetElectionTimeout()
	n.send(Message{Type: MsgReadResp, To: m.From, Term: n.term, Read: m.Read})
}

func (n *Node) stepReadResp(m Message) {
	if n.role != Leader || m.Term != n.term || m.Reject {
		return
	}
	n.readAck[m.From] = max(n.readAck[m.From], m.Read)
	n.maybeConfirmRead()
}
