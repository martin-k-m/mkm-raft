package raft

// raftLog is the in-memory replicated log. Entries are held contiguously behind
// a sentinel at slice position 0, which carries the (Term, Index) of the last
// entry the log no longer holds. A snapshot covers that entry, and may cover more:
// see Config.TrailingEntries. With nothing discarded the sentinel is {Term: 0, Index: 0} and a real entry's Index equals its slice
// position; after compaction every lookup is offset by the sentinel's index.
//
// Every index-to-slot conversion goes through offset and at, so the compaction
// seam is one line of arithmetic rather than a rule to remember.
type raftLog struct {
	entries   []Entry // entries[0] is the sentinel: the last entry discarded
	committed uint64  // highest index known to be committed
}

func newLog() *raftLog {
	return &raftLog{entries: []Entry{{Term: 0, Index: 0}}}
}

// offset is the index of the last entry discarded, and so the index just below
// the first entry this log still holds. It is never above the snapshot's index.
// Zero when nothing has been compacted.
func (l *raftLog) offset() uint64 { return l.entries[0].Index }

// at returns the entry at index i. The caller must have established that i is
// in (offset, lastIndex].
func (l *raftLog) at(i uint64) Entry { return l.entries[i-l.offset()] }

// has reports whether index i is still held as a real entry.
func (l *raftLog) has(i uint64) bool { return i > l.offset() && i <= l.lastIndex() }

// lastIndex is the index of the final entry, or the sentinel's if the log holds
// none.
func (l *raftLog) lastIndex() uint64 {
	return l.entries[len(l.entries)-1].Index
}

// lastTerm is the term of the final entry, or the sentinel's if the log holds
// none.
func (l *raftLog) lastTerm() uint64 {
	return l.entries[len(l.entries)-1].Term
}

// term returns the term of the entry at index i. The last discarded index
// answers from the sentinel, which is why a compacted log can still satisfy the
// AppendEntries consistency check at exactly that index. An index below that
// or past the end has no term here and returns 0; callers that need to
// tell "term 0" from "not available" ask has or matchTerm.
func (l *raftLog) term(i uint64) uint64 {
	if i == l.offset() {
		return l.entries[0].Term
	}
	if !l.has(i) {
		return 0
	}
	return l.at(i).Term
}

// matchTerm reports whether the log has an entry at index i whose term is t. It
// is the AppendEntries consistency check: a follower only accepts entries that
// follow a prev-entry it already agrees with.
func (l *raftLog) matchTerm(i, t uint64) bool {
	if i != l.offset() && !l.has(i) {
		return false
	}
	return l.term(i) == t
}

// upToDate reports whether a log ending at (lastI, lastT) is at least as
// up-to-date as this one, by Raft's rule: a higher last term wins; on equal last
// terms the longer log wins. This is the restriction that makes a node refuse to
// vote for a candidate that would lose committed entries.
func (l *raftLog) upToDate(lastI, lastT uint64) bool {
	return lastT > l.lastTerm() || (lastT == l.lastTerm() && lastI >= l.lastIndex())
}

// newer reports whether a log ending at (lastI, lastT) is strictly ahead of this
// one by the same rule.
func (l *raftLog) newer(lastI, lastT uint64) bool {
	return lastT > l.lastTerm() || (lastT == l.lastTerm() && lastI > l.lastIndex())
}

// append adds entries to the end of the log. The caller guarantees their indices
// continue from lastIndex; used by a leader appending its own proposals.
func (l *raftLog) append(ents ...Entry) {
	l.entries = append(l.entries, ents...)
}

// maybeAppend performs the follower side of AppendEntries. If the log contains a
// matching entry at (prevIndex, prevTerm), it splices ents in after it —
// truncating at the first index whose term disagrees, then appending the rest,
// and leaving already-matching entries untouched — and returns the index of the
// last entry now guaranteed present, with ok = true. If the prev-entry does not
// match, it makes no change and returns ok = false.
//
// lastNew is what the follower reports back as matching the leader, so it must
// not reach past what is known to match: what this message proved, or what is
// already committed. Entries further on may be left over from an old leader,
// and counting them would commit entries this node does not hold.
//
// A prevIndex below the sentinel passes the consistency check without a term to
// compare against. That is sound rather than a shortcut: only entries a snapshot
// covers are discarded, and a snapshot is built only from committed entries, so
// every index down there is already agreed cluster-wide.
func (l *raftLog) maybeAppend(prevIndex, prevTerm uint64, ents []Entry) (lastNew uint64, ok bool) {
	if prevIndex < l.offset() {
		lastNew = max(l.committed, prevIndex+uint64(len(ents)))
		for len(ents) > 0 && ents[0].Index <= l.offset() {
			ents = ents[1:]
		}
		if len(ents) > 0 {
			l.splice(ents)
		}
		return lastNew, true
	}
	if !l.matchTerm(prevIndex, prevTerm) {
		return 0, false
	}
	lastNew = prevIndex + uint64(len(ents))
	l.splice(ents)
	return lastNew, true
}

// rejectHint tells the leader where to try next, after its entry at prev did not
// match ours. If we do not reach prev, that is our last index. Otherwise term is
// the one we hold at prev, and index is where the term before it ends. The leader
// continues from its own last entry of that term if it has one, since every log
// with entries of a term agrees up to where the shorter one leaves it, and from
// index if it has none. Going back an entry at a time instead can take
// so long that the leader is deposed before it is done.
func (l *raftLog) rejectHint(prev uint64) (index, term uint64) {
	if prev > l.lastIndex() {
		return l.lastIndex(), 0
	}
	// Committed entries always match, so there is no reason to go below them.
	t := l.term(prev)
	for prev > l.committed && l.term(prev) == t {
		prev--
	}
	return prev, t
}

// lastOfTerm is the index of the last entry of term t still known here, or 0.
func (l *raftLog) lastOfTerm(t uint64) uint64 {
	for i := len(l.entries) - 1; i >= 0 && l.entries[i].Term >= t; i-- {
		if l.entries[i].Term == t {
			return l.entries[i].Index
		}
	}
	return 0
}

// splice writes ents into the log at their own indices, keeping any entry that
// already agrees and dropping the tail from the first that does not. Every
// entry must have Index > offset.
func (l *raftLog) splice(ents []Entry) {
	for _, e := range ents {
		if e.Index <= l.lastIndex() {
			if l.term(e.Index) == e.Term {
				continue // already present and agreeing; do not disturb it
			}
			// Conflict: this and everything after it is wrong. Drop the tail.
			l.entries = l.entries[:e.Index-l.offset()]
		}
		l.entries = append(l.entries, e)
	}
}

// commitTo advances the commit index to i, never backwards and never past the
// last entry.
func (l *raftLog) commitTo(i uint64) {
	if i > l.committed {
		if i > l.lastIndex() {
			i = l.lastIndex()
		}
		l.committed = i
	}
}

// maxEntries limits a message of tiny entries, whose size is not in their data.
const maxEntries = 16 << 10

// slice returns the entries after index `from`, up to limit bytes of data but at
// least one. Used by a leader to build the Entries of an AppendEntries.
// A `from` below the sentinel returns nothing, because those entries are gone;
// the caller checks that first and sends a snapshot instead.
func (l *raftLog) slice(from uint64, limit int) []Entry {
	if from < l.offset() || from >= l.lastIndex() {
		return nil
	}
	rest := l.entries[from-l.offset()+1:]
	n, size := 1, len(rest[0].Data)
	for n < len(rest) && size+len(rest[n].Data) <= limit && n < maxEntries {
		size += len(rest[n].Data)
		n++
	}
	return append([]Entry(nil), rest[:n]...)
}

// compact discards every entry at or below index i, leaving a sentinel that
// remembers i and its term. It is a no-op for an index already compacted, and
// refuses an index the log does not hold, so a caller cannot cut away an entry
// whose term it could not have known.
func (l *raftLog) compact(i uint64) bool {
	if i <= l.offset() {
		return false
	}
	if !l.has(i) {
		return false
	}
	keep := l.entries[i-l.offset()+1:]
	entries := make([]Entry, 0, len(keep)+1)
	entries = append(entries, Entry{Term: l.term(i), Index: i})
	entries = append(entries, keep...)
	l.entries = entries
	return true
}

// restore replaces the whole log with a sentinel at (index, term), discarding
// everything it held. Used when a follower installs a snapshot that starts
// beyond what it has.
func (l *raftLog) restore(index, term uint64) {
	l.entries = []Entry{{Term: term, Index: index}}
	if index > l.committed {
		l.committed = index
	}
}
