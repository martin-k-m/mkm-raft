package server

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"log"
	"maps"
	"slices"

	"github.com/martin-k-m/quorum/internal/raft"
)

// A node that comes back with an empty disk under its old id has forgotten which
// votes it gave and which entries it acknowledged. The others may still count on
// both, so it must not take part (docs/BUGS.md §38). It cannot know this by
// itself: to the node, an empty disk looks like its first start.
//
// So every disk gets a random number when a node first starts on it, kept in the
// log. Each message carries the numbers its sender knows, for all nodes, and a
// node remembers the first one it hears for each id. Messages from another disk
// under the same id are dropped, and a node that hears that its own id belonged to
// another disk stops.

// wrongDisk is what a node panics with when its id belongs to another disk.
type wrongDisk struct{ id, toldBy uint64 }

func (e wrongDisk) Error() string {
	return fmt.Sprintf("server: node %d has run before with another disk (node %d remembers it). This disk is missing the votes and entries of that one, "+
		"so the node cannot safely continue under this id. Bring the old data directory back, or use a new id with an empty one", e.id, e.toldBy)
}

// nameDisk gives this node's disk its number, if it has none yet.
func (s *Server) nameDisk() error {
	if s.store.Disks()[s.cfg.ID] != 0 {
		return nil
	}
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Errorf("server: number for this disk: %w", err)
	}
	return s.store.SaveDisk(s.cfg.ID, binary.BigEndian.Uint64(b[:])|1) // 0 means unknown
}

// fromKnownDisk reports whether m may be acted on, and remembers disks it had not
// heard of. A node that runs a version without this sends no numbers. It is
// trusted until the first time it does send one.
func (s *Server) fromKnownDisk(m raft.Message) bool {
	known := s.store.Disks()
	if d := known[m.From]; d != 0 && m.Disks[m.From] != d {
		if !s.strangers[m.From] {
			s.strangers[m.From] = true
			log.Printf("server: WARNING: node %d is running with another disk than before. Its messages are ignored: it needs a new id", m.From)
		}
		return false
	}
	if d := m.Disks[s.cfg.ID]; d != 0 && d != known[s.cfg.ID] {
		panic(wrongDisk{s.cfg.ID, m.From})
	}
	for _, id := range slices.Sorted(maps.Keys(m.Disks)) {
		if known[id] != 0 {
			continue
		}
		// Durable before the message counts for anything.
		if err := s.store.SaveDisk(id, m.Disks[id]); err != nil {
			panic(fmt.Sprintf("server: durable disk number write failed, cannot safely continue: %v", err))
		}
	}
	return true
}
