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

export function reducer(state: State, _action: Action): State {
  return state
}

export function isUp(_node: NodeState): boolean {
  return false
}

export function leaderOf(_nodes: NodeState[]): NodeState | undefined {
  return undefined
}

export function warning(_nodes: NodeState[]): string | undefined {
  return undefined
}

export function share(_index: number, _highest: number): number {
  return 0
}
