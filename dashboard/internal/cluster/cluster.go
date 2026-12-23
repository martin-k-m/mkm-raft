// Package cluster holds what the dashboard knows about the cluster: one
// NodeState per node, and the events that follow from how those states change.
package cluster

import "time"

// NodeState is one node's view of itself at one moment.
type NodeState struct {
	ID        uint64 `json:"id"`
	Reachable bool   `json:"reachable"` // the node's process answered
	Running   bool   `json:"running"`   // its Raft server is started
	Role      string `json:"role"`
	Term      uint64 `json:"term"`
	Leader    uint64 `json:"leader"` // who this node thinks leads; 0 is nobody
	LastIndex uint64 `json:"lastIndex"`
	Committed uint64 `json:"committed"`
	Applied   uint64 `json:"applied"`
	// Progress is how much of the log the leader knows each node has stored.
	// Only a leader fills it in.
	Progress map[uint64]uint64 `json:"progress,omitempty"`
}

// Up reports whether the node is taking part in the cluster.
func (s NodeState) Up() bool { return s.Reachable && s.Running }

// Event is one line of the history.
type Event struct {
	ID      int64     `json:"id"`
	At      time.Time `json:"at"`
	Kind    string    `json:"kind"`
	Node    uint64    `json:"node,omitempty"`
	Term    uint64    `json:"term,omitempty"`
	Message string    `json:"message"`
}
