import { type FormEvent, useState } from 'react'
import { getKey, putKey } from '../api'

export function KvPanel() {
  const [key, setKey] = useState('')
  const [value, setValue] = useState('')
  const [result, setResult] = useState('')
  const [busy, setBusy] = useState(false)

  // A write can wait a few seconds when there is no majority, so the buttons
  // stay off until the answer is back.
  async function run(op: () => Promise<string>) {
    setBusy(true)
    setResult('Waiting for the cluster...')
    try {
      setResult(await op())
    } catch (err) {
      setResult(`Failed: ${(err as Error).message}`)
    } finally {
      setBusy(false)
    }
  }

  const put = (e: FormEvent) => {
    e.preventDefault()
    void run(async () => {
      const { node } = await putKey(key, value)
      return `Committed ${key} = ${value} on node ${node}.`
    })
  }

  const get = () =>
    void run(async () => {
      const reply = await getKey(key)
      return reply.found ? `${key} = ${reply.value} (node ${reply.node})` : `${key} is not set (node ${reply.node})`
    })

  return (
    <section>
      <h2>Keys</h2>
      <form onSubmit={put}>
        <label>
          Key <input value={key} onChange={(e) => setKey(e.target.value)} />
        </label>
        <label>
          Value <input value={value} onChange={(e) => setValue(e.target.value)} />
        </label>
        <button type="submit" disabled={busy || !key}>
          Put
        </button>
        <button type="button" onClick={get} disabled={busy || !key}>
          Get
        </button>
      </form>
      <p role="status">{result}</p>
    </section>
  )
}
