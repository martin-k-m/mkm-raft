import { useState } from 'react'
import { controlNode } from '../api'
import { isUp, share } from '../state'
import type { NodeState } from '../types'

interface Props {
  node: NodeState
  leads: boolean
  highest: number // the longest log among the nodes that are up
  matched?: number // how much of the log the leader knows this node has
}

export function NodeCard({ node, leads, highest, matched }: Props) {
  const [problem, setProblem] = useState('')
  const [busy, setBusy] = useState(false)
  const up = isUp(node)
  const badge = !node.reachable ? 'unreachable' : !node.running ? 'stopped' : node.role
  const action = node.running ? 'stop' : 'start'

  async function control() {
    setBusy(true)
    setProblem('')
    try {
      await controlNode(node.id, action)
    } catch (err) {
      setProblem((err as Error).message)
    } finally {
      setBusy(false)
    }
  }

  return (
    <article aria-label={`Node ${node.id}`} className={`card ${up ? '' : 'down'} ${leads ? 'leads' : ''}`}>
      <header>
        <h2>Node {node.id}</h2>
        <span className="badge">{badge}</span>
      </header>
      {up && (
        <>
          <dl>
            <dt>Term</dt>
            <dd>{node.term}</dd>
            <dt>Log</dt>
            <dd>{node.lastIndex}</dd>
            <dt>Committed</dt>
            <dd>{node.committed}</dd>
            <dt>Applied</dt>
            <dd>{node.applied}</dd>
            {matched !== undefined && (
              <>
                <dt>Leader has confirmed</dt>
                <dd>{matched}</dd>
              </>
            )}
          </dl>
          <div className="bar" title={`committed ${node.committed} of ${highest}`}>
            <div className="stored" style={{ width: `${share(node.lastIndex, highest)}%` }} />
            <div className="committed" style={{ width: `${share(node.committed, highest)}%` }} />
          </div>
        </>
      )}
      {node.reachable && (
        <button onClick={control} disabled={busy}>
          {action === 'stop' ? 'Stop' : 'Start'}
        </button>
      )}
      {problem && <p className="problem">{problem}</p>}
    </article>
  )
}
