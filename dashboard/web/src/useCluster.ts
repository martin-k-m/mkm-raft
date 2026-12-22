import { useEffect, useReducer } from 'react'
import { getHistory } from './api'
import { initialState, reducer } from './state'

// Keeps the state in step with the server. EventSource reconnects by itself;
// each time it does, the history is read again to fill the gap.
export function useCluster() {
  const [state, dispatch] = useReducer(reducer, initialState)

  useEffect(() => {
    const stream = new EventSource('/api/stream')
    stream.onopen = () => {
      dispatch({ type: 'live', live: true })
      getHistory()
        .then((events) => dispatch({ type: 'events', events }))
        .catch((err) => console.error('history:', err))
    }
    stream.onerror = () => dispatch({ type: 'live', live: false })
    stream.addEventListener('cluster', (e) => dispatch({ type: 'cluster', nodes: JSON.parse(e.data) }))
    stream.addEventListener('history', (e) => dispatch({ type: 'events', events: [JSON.parse(e.data)] }))
    return () => stream.close()
  }, [])

  return state
}
