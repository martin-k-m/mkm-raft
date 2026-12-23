import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { App } from './App'
import type { NodeState } from './types'

class FakeStream {
  static last: FakeStream
  onopen: (() => void) | null = null
  onerror: (() => void) | null = null
  closed = false
  private listeners: Record<string, (e: { data: string }) => void> = {}
  constructor(readonly url: string) {
    FakeStream.last = this
  }
  addEventListener(name: string, fn: (e: { data: string }) => void) {
    this.listeners[name] = fn
  }
  send(name: string, value: unknown) {
    this.listeners[name]?.({ data: JSON.stringify(value) })
  }
  close() {
    this.closed = true
  }
}

const node = (id: number, over: Partial<NodeState> = {}): NodeState => ({
  id, reachable: true, running: true, role: 'follower', term: 3,
  leader: 2, lastIndex: 10, committed: 10, applied: 10, ...over,
})

const cluster = [
  node(1),
  node(2, { role: 'leader', progress: { '1': 10, '2': 10, '3': 4 } }),
  node(3, { running: false, role: '' }),
]

let replies: Record<string, { status: number; body: unknown }>
const fetchMock = vi.fn(async (path: string, init?: RequestInit) => {
  const { status, body } = replies[`${init?.method ?? 'GET'} ${path}`] ?? { status: 200, body: [] }
  return new Response(JSON.stringify(body), { status })
})

beforeEach(() => {
  replies = {}
  fetchMock.mockClear()
  vi.stubGlobal('fetch', fetchMock)
  vi.stubGlobal('EventSource', FakeStream)
})
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

async function open() {
  const view = render(<App />)
  await act(async () => {
    FakeStream.last.onopen?.()
    FakeStream.last.send('cluster', cluster)
  })
  return view
}

const card = (id: number) => within(screen.getByRole('article', { name: `Node ${id}` }))
const write = (name: string) => fetchMock.mock.calls.find(([, init]) => init?.method === name)

describe('App', () => {
  it('shows each node, and the leader and term', async () => {
    await open()
    expect(screen.getByTestId('summary').textContent).toContain('Leader: node 2, term 3')
    expect(card(2).getByText('leader')).toBeTruthy()
    expect(card(3).getByText('stopped')).toBeTruthy()
    expect(card(1).getByText('follower')).toBeTruthy()
  })

  it('offers stop for a running node and start for a stopped one', async () => {
    await open()
    await act(async () => fireEvent.click(card(1).getByRole('button', { name: 'Stop' })))
    expect(write('POST')?.[0]).toBe('/api/nodes/1/stop')
    expect(write('POST')?.[1]?.headers).toEqual({ 'Content-Type': 'application/json' })
    expect(card(3).getByRole('button', { name: 'Start' })).toBeTruthy()
    expect(card(3).queryByRole('button', { name: 'Stop' })).toBeNull()
  })

  it('writes a key and says it committed', async () => {
    await open()
    replies['PUT /api/kv/a%20b'] = { status: 200, body: { ok: true, node: 2 } }
    fireEvent.change(screen.getByLabelText('Key'), { target: { value: 'a b' } })
    fireEvent.change(screen.getByLabelText('Value'), { target: { value: 'red' } })
    await act(async () => fireEvent.click(screen.getByRole('button', { name: 'Put' })))
    expect(write('PUT')?.[1]?.body).toBe('{"value":"red"}')
    expect(screen.getByRole('status').textContent).toBe('Committed a b = red on node 2.')
  })

  it('reads a key, found or not', async () => {
    await open()
    replies['GET /api/kv/k'] = { status: 200, body: { found: true, value: 'v', node: 2 } }
    replies['GET /api/kv/none'] = { status: 200, body: { found: false, value: '', node: 2 } }
    fireEvent.change(screen.getByLabelText('Key'), { target: { value: 'k' } })
    await act(async () => fireEvent.click(screen.getByRole('button', { name: 'Get' })))
    expect(screen.getByRole('status').textContent).toBe('k = v (node 2)')
    fireEvent.change(screen.getByLabelText('Key'), { target: { value: 'none' } })
    await act(async () => fireEvent.click(screen.getByRole('button', { name: 'Get' })))
    expect(screen.getByRole('status').textContent).toBe('none is not set (node 2)')
  })

  it('shows the server’s reason when a write fails', async () => {
    await open()
    replies['PUT /api/kv/k'] = { status: 504, body: { error: 'not confirmed' } }
    fireEvent.change(screen.getByLabelText('Key'), { target: { value: 'k' } })
    await act(async () => fireEvent.click(screen.getByRole('button', { name: 'Put' })))
    expect(screen.getByRole('status').textContent).toBe('Failed: not confirmed')
  })

  it('lists history from the database and from the stream', async () => {
    const at = '2026-12-22T00:00:00Z'
    replies['GET /api/events?limit=100'] = { status: 200, body: [{ id: 1, at, kind: 'put', message: 'older' }] }
    await open()
    await act(async () => FakeStream.last.send('history', { id: 2, at, kind: 'term', message: 'newer' }))
    const rows = screen.getAllByRole('listitem').map((li) => li.textContent)
    expect(rows[0]).toContain('newer')
    expect(rows[1]).toContain('older')
  })

  it('says when the stream drops, and closes it on leaving', async () => {
    const view = await open()
    act(() => FakeStream.last.onerror?.())
    expect(screen.getByRole('alert').textContent).toContain('Lost the connection')
    view.unmount()
    expect(FakeStream.last.closed).toBe(true)
  })
})
