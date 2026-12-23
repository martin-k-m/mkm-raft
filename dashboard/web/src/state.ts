import type { ClusterEvent, NodeState } from './types'

export interface State {
  nodes: NodeState[]
  events: ClusterEvent[] // newest first
  live: boolean
}

export type Action =
  | { type: 'live'; live: boolean }
  | { type: 'cluster'; nodes: NodeState[] }
  | { type: 'events'; events: ClusterEvent[] }

export const initialState: State = { nodes: [], events: [], live: false }
export const keptEvents = 100

export function reducer(state: State, action: Action): State {
  switch (action.type) {
    case 'live':
      return { ...state, live: action.live }
    case 'cluster':
      return { ...state, nodes: action.nodes }
    case 'events': {
      // The history request and the live stream overlap, so merge by id.
      const byId = new Map([...state.events, ...action.events].map((e) => [e.id, e]))
      const events = [...byId.values()].sort((a, b) => b.id - a.id).slice(0, keptEvents)
      return { ...state, events }
    }
  }
}

export function isUp(node: NodeState): boolean {
  return node.reachable && node.running
}

// There is no check-quorum, so a cut-off leader can still claim the role. The
// claim with the higher term is the real one.
export function leaderOf(nodes: NodeState[]): NodeState | undefined {
  return nodes.filter((n) => isUp(n) && n.role === 'leader').sort((a, b) => b.term - a.term)[0]
}

export function warning(nodes: NodeState[]): string | undefined {
  if (nodes.length === 0) return undefined
  const up = nodes.filter(isUp).length
  const majority = Math.floor(nodes.length / 2) + 1
  if (up < majority) {
    return `${up} of ${nodes.length} nodes ${up === 1 ? 'is' : 'are'} up. Nothing can commit until ${majority} are.`
  }
  return leaderOf(nodes) ? undefined : 'No leader right now. An election is under way.'
}

export function share(index: number, highest: number): number {
  return highest === 0 ? 0 : Math.min(100, Math.round((index / highest) * 100))
}
