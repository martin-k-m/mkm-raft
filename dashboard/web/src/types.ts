// These mirror the JSON from the Go API (internal/cluster). Keep them in step.
export interface NodeState {
  id: number
  reachable: boolean
  running: boolean
  role: string
  term: number
  leader: number
  lastIndex: number
  committed: number
  applied: number
  progress?: Record<string, number>
}

export interface ClusterEvent {
  id: number
  at: string
  kind: string
  node?: number
  term?: number
  message: string
}
