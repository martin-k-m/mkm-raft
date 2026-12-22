import { EventLog } from './components/EventLog'
import { KvPanel } from './components/KvPanel'
import { NodeCard } from './components/NodeCard'
import { isUp, leaderOf, warning } from './state'
import { useCluster } from './useCluster'

export function App() {
  const { nodes, events, live } = useCluster()
  const leader = leaderOf(nodes)
  const highest = Math.max(0, ...nodes.filter(isUp).map((n) => n.lastIndex))
  const alert = live ? warning(nodes) : 'Lost the connection to the dashboard. Trying again.'

  return (
    <main>
      <h1>quorum cluster</h1>
      <p data-testid="summary">
        {leader ? `Leader: node ${leader.id}, term ${leader.term}` : 'No leader'}
      </p>
      {alert && <p role="alert">{alert}</p>}
      <div className="cards">
        {nodes.map((n) => (
          <NodeCard
            key={n.id}
            node={n}
            leads={n.id === leader?.id}
            highest={highest}
            matched={leader?.progress?.[n.id]}
          />
        ))}
      </div>
      <KvPanel />
      <EventLog events={events} />
    </main>
  )
}
