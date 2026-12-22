package cluster

// Tracker turns successive polls of the cluster into events.
type Tracker struct{}

// Observe compares this poll with what came before and returns what changed.
func (t *Tracker) Observe(states []NodeState) []Event { return nil }
