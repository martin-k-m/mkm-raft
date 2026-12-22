import type { ClusterEvent } from '../types'

export function EventLog({ events }: { events: ClusterEvent[] }) {
  return (
    <section>
      <h2>History</h2>
      {events.length === 0 && <p>Nothing yet. Stop the leader and watch.</p>}
      <ol className="events">
        {events.map((e) => (
          <li key={e.id} className={e.kind}>
            <time dateTime={e.at}>{new Date(e.at).toLocaleTimeString()}</time>
            <span>{e.message}</span>
          </li>
        ))}
      </ol>
    </section>
  )
}
