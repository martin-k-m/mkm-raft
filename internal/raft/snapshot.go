package raft

import (
	"errors"
	"slices"
)

var (
	// ErrCompacted: the index is at or below what a snapshot already covers.
	ErrCompacted = errors.New("raft: index is already covered by a snapshot")
	// ErrUncommitted: refusing to snapshot past the commit index. A snapshot
	// replaces log entries with state, and an uncommitted entry can still be
	// overwritten by a future leader; folding one into a snapshot would make
	// that impossible and lose an entry the cluster never agreed on.
	ErrUncommitted = errors.New("raft: cannot snapshot past the commit index")
	// ErrUnavailable: the index is past the end of the log.
	ErrUnavailable = errors.New("raft: index is past the end of the log")
)

// Snapshot returns the snapshot this node is currently holding, or nil. A
// leader sends it to any follower that has fallen behind the compaction point.
func (n *Node) Snapshot() *Snapshot { return n.snap }

// FirstIndex is the lowest index the log still holds as an entry. It is 1 until
// something is discarded, and never above SnapshotIndex()+1.
func (n *Node) FirstIndex() uint64 { return n.log.offset() + 1 }

// SnapshotIndex is the index of the last entry covered by the snapshot, or 0.
func (n *Node) SnapshotIndex() uint64 {
	if n.snap == nil {
		return 0
	}
	return n.snap.Index
}

// Compact folds every committed entry up to and including index into a
// snapshot, discards all but the last Config.TrailingEntries of them from the
// log, and keeps the snapshot for replication to followers that need it. data is the state machine's serialized contents as
// of exactly that index; raft does not interpret it and only hands it back.
//
// The caller must apply index to the state machine before calling, or the
// snapshot would claim to contain state the machine has not produced yet.
func (n *Node) Compact(index uint64, data []byte) error {
	if index <= n.SnapshotIndex() {
		return ErrCompacted
	}
	if index > n.log.committed {
		return ErrUncommitted
	}
	if !n.log.has(index) {
		return ErrUnavailable
	}
	snap := &Snapshot{
		Index:  index,
		Term:   n.log.term(index),
		Config: n.configAt(index),
		Data:   data,
	}
	// base becomes the configuration as of the snapshot, because recomputeConfig
	// scans back only as far as the log now reaches. Without this a later
	// recompute would fall through to the bootstrap configuration and silently
	// restore a membership the cluster has already left. The trailing entries may
	// include older membership entries. They do no harm: the last one at or below
	// the snapshot is what snap.Config was read from.
	n.base = snap.Config
	n.log.compact(index - min(index, n.trailing))
	n.snap = snap
	return nil
}

// configAt returns the configuration in force as of index: the latest
// membership entry at or below it, or the current base if the log holds none.
// index must not be below the snapshot, which is as far back as base is right.
func (n *Node) configAt(index uint64) Configuration {
	for i := len(n.log.entries) - 1; i >= 1; i-- {
		e := n.log.entries[i]
		if e.Index > index || e.Type != EntryConfChange {
			continue
		}
		decoded, err := DecodeConfiguration(e.Data)
		if err != nil {
			panic("raft: undecodable configuration entry in the log: " + err.Error())
		}
		return decoded
	}
	return n.base
}

// PendingSnapshot removes and returns a snapshot this node has accepted from a
// leader and not yet handed back. The caller must restore it into the state
// machine before applying any further committed entry; until it does, the state
// machine and the log disagree about what has been applied.
func (n *Node) PendingSnapshot() *Snapshot {
	s := n.pending
	n.pending = nil
	return s
}

// stepSnap is the follower side of InstallSnapshot. A snapshot that does not
// reach past what this node has already committed is discarded: it can only
// lose information, and installing it would drop entries the node holds.
func (n *Node) stepSnap(m Message) {
	if m.Term < n.term || m.Snap == nil {
		n.send(Message{Type: MsgAppResp, To: m.From, Term: n.term, Reject: true, Match: n.log.lastIndex()})
		return
	}
	n.role = Follower
	n.lead = m.From
	n.resetElectionTimeout()

	s := m.Snap
	if s.Index <= n.log.committed {
		// Already have everything in it. Answer with the commit index so the
		// leader stops sending snapshots and resumes ordinary replication. Not
		// with the last index: the entries past the commit index may be left
		// over from an old leader, and the leader would count them as its own.
		n.send(Message{Type: MsgAppResp, To: m.From, Term: n.term, Match: n.log.committed})
		return
	}
	// If the log already holds the snapshot's last entry and agrees on its term,
	// the prefix is redundant and compaction is enough. Discarding the whole log
	// instead would throw away entries after it that the leader has not resent.
	if n.log.matchTerm(s.Index, s.Term) {
		n.log.compact(s.Index)
		n.log.commitTo(s.Index)
	} else {
		n.log.restore(s.Index, s.Term)
	}
	n.base = s.Config
	n.snap = s
	n.pending = s
	n.recomputeConfig()
	// Only the snapshot itself has been shown to match. Entries kept after it
	// are unchecked until an AppendEntries covers them.
	n.send(Message{Type: MsgAppResp, To: m.From, Term: n.term, Match: s.Index})
}

// RestoreSnapshot seeds a node from a snapshot read off disk at startup, before
// its log is replayed. Call it once, after New and before Restore.
func (n *Node) RestoreSnapshot(s *Snapshot) {
	n.log.restore(s.Index, s.Term)
	n.base = s.Config
	n.config = s.Config
	n.snap = s
}

// keepTrailing is the last part of Restore. It puts back up to TrailingEntries of
// the entries on disk that the snapshot covers.
//
// It does so only if the disk also holds the snapshot's own last entry, with the
// same term. Then every entry before it is the one the snapshot was made from (the
// Log Matching Property). A log that ends earlier or disagrees there is left from
// before a leader's snapshot was installed, and may hold entries that were never
// committed.
//
// The oldest entry used becomes the sentinel, since the disk does not say which
// term came before it. So a restart can cost one trailing entry.
func (n *Node) keepTrailing(entries []Entry) {
	if n.snap == nil || n.trailing == 0 {
		return
	}
	at := slices.IndexFunc(entries, func(e Entry) bool { return e.Index == n.snap.Index })
	if at < 0 || entries[at].Term != n.snap.Term {
		return
	}
	from := at
	for from > 0 && uint64(at-from) < n.trailing && entries[from-1].Index+1 == entries[from].Index {
		from--
	}
	log := []Entry{{Term: entries[from].Term, Index: entries[from].Index}}
	log = append(log, entries[from+1:at+1]...)
	n.log.entries = append(log, n.log.entries[1:]...)
}
