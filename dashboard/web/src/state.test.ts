import { describe, expect, it } from 'vitest'
import { initialState, keptEvents, leaderOf, reducer, share, warning } from './state'
import type { ClusterEvent, NodeState } from './types'

export function node(id: number, over: Partial<NodeState> = {}): NodeState {
  return {
    id, reachable: true, running: true, role: 'follower', term: 1,
    leader: 0, lastIndex: 0, committed: 0, applied: 0, ...over,
  }
}

const event = (id: number): ClusterEvent => ({ id, at: '2026-12-22T00:00:00Z', kind: 'put', message: `event ${id}` })

describe('reducer', () => {
  it('replaces the nodes on each cluster message', () => {
    const one = reducer(initialState, { type: 'cluster', nodes: [node(1)] })
    const two = reducer(one, { type: 'cluster', nodes: [node(1, { term: 2 })] })
    expect(two.nodes).toEqual([node(1, { term: 2 })])
  })

  // The history is fetched after the stream opens, so the two overlap.
  it('merges events by id, newest first', () => {
    const live = reducer(initialState, { type: 'events', events: [event(3)] })
    const merged = reducer(live, { type: 'events', events: [event(3), event(2), event(1)] })
    expect(merged.events.map((e) => e.id)).toEqual([3, 2, 1])
    const next = reducer(merged, { type: 'events', events: [event(4)] })
    expect(next.events.map((e) => e.id)).toEqual([4, 3, 2, 1])
  })

  it('keeps only the newest events', () => {
    const events = Array.from({ length: keptEvents + 5 }, (_, i) => event(i + 1))
    const state = reducer(initialState, { type: 'events', events })
    expect(state.events).toHaveLength(keptEvents)
    expect(state.events[0].id).toBe(keptEvents + 5)
  })

  it('tracks whether the stream is connected', () => {
    expect(reducer(initialState, { type: 'live', live: true }).live).toBe(true)
  })
})

describe('leaderOf', () => {
  it('ignores a stopped node and prefers the higher term', () => {
    const nodes = [
      node(1, { role: 'leader', term: 2 }),
      node(2, { role: 'leader', term: 5, running: false }),
      node(3, { role: 'leader', term: 3 }),
    ]
    expect(leaderOf(nodes)?.id).toBe(3)
    expect(leaderOf([node(1)])).toBeUndefined()
  })
})

describe('warning', () => {
  it('says when there is no majority', () => {
    const nodes = [node(1, { role: 'leader' }), node(2, { running: false }), node(3, { reachable: false })]
    expect(warning(nodes)).toBe('1 of 3 nodes is up. Nothing can commit until 2 are.')
  })

  it('says when a majority has no leader yet', () => {
    expect(warning([node(1), node(2), node(3, { running: false })])).toBe('No leader right now. An election is under way.')
  })

  it('is quiet when healthy or before the first poll', () => {
    expect(warning([node(1, { role: 'leader' }), node(2), node(3)])).toBeUndefined()
    expect(warning([])).toBeUndefined()
  })
})

describe('share', () => {
  it('is a percentage of the longest log', () => {
    expect(share(5, 10)).toBe(50)
    expect(share(0, 0)).toBe(0)
    expect(share(12, 10)).toBe(100)
  })
})
