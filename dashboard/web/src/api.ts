import type { ClusterEvent } from './types'

export interface KvReply {
  node: number
  found?: boolean
  value?: string
}

// Writes carry a JSON content type even without a body: the API refuses them
// otherwise, so that other web pages cannot send them.
async function request<T>(method: 'GET' | 'POST' | 'PUT', path: string, body?: unknown): Promise<T> {
  const res = await fetch(path, {
    method,
    headers: method === 'GET' ? undefined : { 'Content-Type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
  })
  const data = await res.json().catch(() => undefined)
  if (!res.ok) throw new Error(data?.error ?? `HTTP ${res.status}`)
  return data as T
}

const keyPath = (key: string) => `/api/kv/${encodeURIComponent(key)}`

export const getHistory = () => request<ClusterEvent[]>('GET', '/api/events?limit=100')
export const controlNode = (id: number, action: 'stop' | 'start') => request('POST', `/api/nodes/${id}/${action}`)
export const putKey = (key: string, value: string) => request<KvReply>('PUT', keyPath(key), { value })
export const getKey = (key: string) => request<KvReply>('GET', keyPath(key))
