# Cluster dashboard

A live page for a three-node quorum cluster: who leads, each node's term and log,
the elections as they happen, buttons to stop and start a node, and put and get.

It was built with Claude Code under Martin Muskov's direction.

## Run it

From the repository root, with Docker:

```sh
docker compose up --build
```

Open <http://localhost:8080>. Stop it with Ctrl-C. `docker compose down -v` also
deletes the nodes' logs and the history.

## How it fits together

```
browser  <-- REST + Server-Sent Events -->  dashboard  -->  Postgres (history)
                                               |
                                     HTTP, every 250 ms
                                               |
                                  node1      node2      node3
                                  (each: quorum server + small agent)
                                      <---- Raft over net/rpc ---->
```

| Where | What it does |
|---|---|
| `cmd/dashnode`, `internal/node` | Runs one quorum server and lets it be stopped, started, read and written over HTTP |
| `cmd/dashboard`, `internal/api` | Polls the three agents, serves REST, streams changes |
| `internal/cluster` | Turns two successive polls into events (node down, new term, new leader) |
| `internal/store` | The event history in Postgres |
| `web/` | React and TypeScript |

No Raft code changed. The agent calls the server's existing `Status`, `Propose`,
`Get`, `Stop` and `New`.

This is a separate Go module, so the store itself keeps having no third-party
dependencies.

## API

| Request | Does |
|---|---|
| `GET /api/cluster` | The last poll of every node |
| `GET /api/events?limit=50` | History, newest first |
| `GET /api/stream` | Server-Sent Events: `cluster` (every poll) and `history` (each new event) |
| `POST /api/nodes/{id}/stop` or `/start` | Stop or start a node's server |
| `PUT /api/kv/{key}` with `{"value":"..."}` | Write through the leader |
| `GET /api/kv/{key}` | Linearizable read through the leader |

Writes need `Content-Type: application/json`, also when the body is empty.

A put can answer:

| Status | Meaning |
|---|---|
| 200 | Committed |
| 503 | No leader. Nothing was sent |
| 504 | Not confirmed. It may still commit later |
| 502 | Lost contact with the node. The outcome is unknown |

## Limits

- No login and no TLS. The dashboard listens on this machine only, and the node
  interfaces and Postgres publish no port. Keep it that way.
- Requiring a JSON content type on writes stops another web page from posting
  here through your browser. It does not stop a DNS rebinding attack.
- The page sees the cluster by polling. A candidate that lasts a few
  milliseconds is never shown; the new term it leaves behind is.
- **Stop** stops the Raft server inside a process that stays up, which is a clean
  shutdown. For a crash, use `docker compose kill node2`, and
  `docker compose up -d node2` to bring the node back.
- A leader that has lost its majority steps down after one to two election
  timeouts. Until then the page can still show it as leader.
- A request that timed out leaves a goroutine waiting on that node until a
  majority returns or the node stops.

## Tests

```sh
cd dashboard && go test ./... -race
```

```sh
cd dashboard/web && npm ci && npm test && npm run build
```

The Postgres test runs when `TEST_DATABASE_URL` is set, and is skipped
otherwise. CI sets it.
