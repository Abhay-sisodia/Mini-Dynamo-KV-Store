# Mini Dynamo KV Store

**A Dynamo-style distributed key-value store in Go, built to answer one question: what does it take for a database to behave well when nodes fail?**

> 🎥 **Demo:** _add a short clip: kill a node mid-write, show the quorum write succeed, hinted handoff deliver, and the Grafana panels recover_

## What it demonstrates

| Problem | How it's solved here |
|---|---|
| Scale out with minimal reshuffling | Consistent hashing with virtual nodes |
| Availability under partial failure | Leaderless replication, tunable quorums (N, R, W) |
| Durability across crashes | Write-ahead log + replay on startup, BadgerDB storage |
| Replicas that were down | Hinted handoff with a retry worker |
| Replicas that drifted | Read repair + periodic anti-entropy |
| Knowing it actually works | Prometheus metrics + Grafana dashboards for latency, errors, quorum outcomes |

## Try the failure scenario

```bash
docker compose -f deploy/docker-compose.yml up -d --build   # 3 nodes + Prometheus + Grafana
curl -X PUT localhost:8081/v1/kv/user42 -H 'Content-Type: application/json' -d '{"value":"hello"}'
docker stop mini-dynamo-node2                              # take a replica down
curl -X PUT localhost:8081/v1/kv/user42 -H 'Content-Type: application/json' \
     -H 'X-Consistency-W: 2' -d '{"value":"still writes"}' # quorum still met with 2 of 3
docker start mini-dynamo-node2                             # hinted handoff catches it up
curl localhost:8082/v1/kv/user42
```
Full API, error model and per-request quorum headers: [docs/api.md](docs/api.md). Grafana: http://localhost:3000

## Trade-offs and what's next

- **Last-write-wins versioning** is simple but loses concurrent writes under clock skew. Next: hybrid logical clocks or vector clocks.
- **Static peer list.** Next: gossip-based membership and failure detection.
- **Full-scan anti-entropy.** Next: Merkle-tree sync for large datasets.
- Then: a chaos test suite with defined SLOs, mTLS, and a Kubernetes deployment.

---





## Architecture overview (Mermaid)

```mermaid
flowchart LR
  Client[Client] -->|HTTP| Node[Node Process]
  Node -->|PUT/GET/DELETE| Handler[HTTP Handlers]
  Handler -->|Append| WAL[Write-Ahead Log]
  Handler -->|Read/Write| Store[Storage Interface]
  Store -->|Badger| Badger[(BadgerDB)]
  Store -->|Memory| Mem[(MemoryStore)]
  Node -->|Debug| Ring[Consistent Hash Ring]
```

## What exists today

Working, local single-node behavior with:
- HTTP API handlers for PUT/GET/DELETE
- Consistent hash ring (vnodes) implementation
- BadgerDB storage integration
- Write-ahead log (WAL) and replay on startup
- Internal replication endpoints (replicate, handoff)
- Quorum coordinator for read/write fan-out using the ring
- Hinted handoff queue with retry worker
- Anti-entropy sync (periodic best-effort reconciliation)
- Prometheus metrics endpoint
- Grafana dashboard provisioning (overview)
- Docker Compose stack for nodes + Prometheus + Grafana
- Read repair coordination (best-effort only)
- Tests for config, ring, storage, WAL, handlers, and versioning

## Repository structure

- `cmd/node`: main entrypoint for a node process
- `internal/config`: environment config loading and validation
- `internal/ring`: consistent hashing with virtual nodes
- `internal/replication`: node-to-node HTTP client
- `internal/coordinator`: quorum read/write coordinator
- `internal/handoff`: hinted handoff queue and retry loop
- `internal/antientropy`: background reconciliation with peers
- `internal/metrics`: Prometheus metrics
- `deploy/prometheus`: Prometheus config
- `deploy/grafana`: Grafana provisioning and dashboards
- `deploy/docker-compose.yml`: local multi-node stack
- `internal/storage`: storage interface + BadgerDB and memory backends
- `internal/wal`: write-ahead log with replay
- `internal/version`: LWW version comparison
- `pkg/api`: API request/response types shared across packages
- `docs/`: additional specs and future docs



## Request flow (PUT) (ASCII)

```
Client
  |
  |  PUT /v1/kv/{key}
  v
Handler
  |  validate key/value + build payload
  |  append to WAL
  v
Storage (Badger)
  |
  +--> 201/200 response
```

## WAL replay flow (ASCII)

```
Node start
  |
  |  open Badger + WAL
  v
WAL Replay
  |
  |  read records line-by-line
  v
Apply to Storage
  |
  +--> ready to serve requests
```

## How to run the node (local)

The node loads configuration from environment variables. The main process is `cmd/node`.

Run:
```
go run ./cmd/node
```

By default it listens on `:8080`. Override with:
```
LISTEN_ADDR=:8080 go run ./cmd/node
```

## Docker Compose (local cluster)

Start a 3-node cluster with Prometheus + Grafana:
```
docker compose -f deploy/docker-compose.yml up -d --build
```

Node ports:
- node1: `http://localhost:8081`
- node2: `http://localhost:8082`
- node3: `http://localhost:8083`

Grafana:
- `http://localhost:3000` (admin/admin)

Prometheus:
- `http://localhost:9090`

## API surface (current)

Client endpoints:
- `PUT /v1/kv/{key}`: stores a value (writes to WAL then storage)
- `GET /v1/kv/{key}`: returns value or 404
- `DELETE /v1/kv/{key}`: tombstones a key

System endpoints:
- `GET /healthz`: returns 200 if the server is up
- `GET /debug/ring`: returns node list and vnode count
- `GET /metrics`: Prometheus metrics

Internal endpoints (used for replication later):
- `POST /internal/replicate`: apply a write with version metadata
- `POST /internal/handoff`: apply a batch of writes
- `GET /internal/keys`: list keys (used by anti-entropy)
- `GET /internal/sync`: trigger a one-time sync with a peer

Full request/response shapes are documented in `docs/api.md`.

## Consistent hashing (ring)

The ring uses consistent hashing with virtual nodes (vnodes).

How it works:
- Each physical node is assigned N vnode tokens.
- A key is hashed to a point on the ring.
- The primary node is the first token encountered clockwise from the key's hash.
- Replicas are the next distinct nodes when walking clockwise.

Current usage:
- The ring is constructed from `PEERS` and `VNODE_COUNT`.
- `/debug/ring` returns ring-derived nodes and vnode count.
- The coordinator uses the ring to pick replica sets for read/write quorums.

## Storage layer

Storage is abstracted by `internal/storage.Store`:
- `Get(key)`
- `Put(key, payload)`
- `Delete(key, payload)`
- `Keys()`
- `Close()`

Implementations:
- `MemoryStore`: in-memory map (used in tests)
- `BadgerStore`: persistent storage with BadgerDB

Values are stored as `api.ValuePayload`, which includes:
- `Value`
- `Version` (timestamp + node id)
- `TTLExpiryMS` (optional)
- `Tombstone` (true for deletes)

## WAL (write-ahead log)

All writes are appended to a WAL before being applied to storage:
- `AppendPut` for PUT
- `AppendDelete` for DELETE

On startup:
- WAL is replayed into storage to recover state.

Fsync modes:
- `WAL_FSYNC_MODE=always`: sync on every entry
- `WAL_FSYNC_MODE=periodic`: sync every 1s in background

WAL file location:
- `${DATA_DIR}/wal.log`

## Hinted handoff

When a replica is unreachable during a write, the coordinator enqueues the write
for later delivery. A background worker periodically retries delivery using
`/internal/handoff`.

Current behavior:
- In-memory queue per target peer
- Retry interval controlled by `HANDOFF_RETRY_MS`
- Best-effort delivery; no persistence yet

## Anti-entropy (MVP)

The node periodically reconciles data with peers:
- Fetches peer keys via `/internal/keys`
- Compares versions with local store (LWW)
- Applies newer values locally or pushes local values to the peer

This is a simple, best-effort implementation. It does not use Merkle trees yet.

## Metrics

Prometheus metrics are exposed at `/metrics`:
- `requests_total{op,method}`
- `errors_total{op,method,status}`
- `request_duration_seconds{op,method}`

## Grafana

Provisioning files live under `deploy/grafana`:
- Datasource: `deploy/grafana/provisioning/datasources/datasource.yml`
- Dashboard provider: `deploy/grafana/provisioning/dashboards/dashboard.yml`
- Dashboard JSON: `deploy/grafana/dashboards/mini-dynamo.json`

Prometheus scrape config is at `deploy/prometheus/prometheus.yml`.

## Versioning and conflict handling

The system uses LWW (Last-Write-Wins):
- Compare `(timestamp_ms, node_id)` lexicographically.
- Newer version overwrites older.
- Older version yields a conflict for internal replication.

Current behavior:
- `/internal/replicate` rejects older versions with HTTP 409.

## Configuration reference

Environment variables (all optional unless noted):
- `NODE_ID`: node identity (defaults to hostname or generated id)
- `PEERS`: comma-separated list of nodes (defaults to `NODE_ID`)
- `SELF_PEER`: the address of this node, must appear in `PEERS`
- `RF`: replication factor (default 3)
- `R`: read quorum (default 2)
- `W`: write quorum (default 2)
- `VNODE_COUNT`: virtual nodes per node (default 128)
- `TIMEOUT_MS`: replica timeout (default 250)
- `WAL_FSYNC_MODE`: `always` or `periodic` (default `periodic`)
- `HANDOFF_RETRY_MS`: retry interval (default 1000)
- `ANTI_ENTROPY_INTERVAL`: interval in ms (default 30000)
- `API_TOKEN`: optional shared secret
- `MAX_KEY_BYTES`: max key size (default 1024)
- `MAX_VALUE_BYTES`: max value size (default 1048576)
- `DATA_DIR`: Badger/WAL directory (default `data`)

The config loader validates:
- `RF >= R` and `RF >= W`
- All sizes and timeouts are positive
- `DATA_DIR` is non-empty
- `SELF_PEER` must exist in `PEERS`

`PEERS` entries can be `host:port` or full URLs (the replication client will add `http://` if missing).

Example config: `.env.example`

## Tests

Run all tests:
```
go test ./...
```

Coverage:
- Config validation (`internal/config`)
- Consistent hashing (`internal/ring`)
- WAL append/replay (`internal/wal`)
- Storage backends (`internal/storage`)
- API handlers and internal endpoints (`cmd/node`)
- Coordinator + handoff (`internal/coordinator`, `internal/handoff`)
- Anti-entropy manager (`internal/antientropy`)
- Version comparison (`internal/version`)

## Current limitations (expected)

- Single process per node (client + internal share the same HTTP port)
- Hinted handoff queue is in-memory only
- Anti-entropy is key-list based (no Merkle trees yet)

## Roadmap (next steps)

1) Durable hinted handoff queue
2) Optional Merkle-tree anti-entropy
3) Alerting + runbooks polish

## Change log (manual)

Latest milestones:
- Added Badger storage backend with a storage interface
- Added WAL with replay on startup
- Added consistent hashing ring with vnodes
- Implemented client and internal HTTP handlers
- Added quorum coordinator and replication HTTP client
- Added hinted handoff queue and retry worker
- Added anti-entropy sync manager and key listing endpoints
- Added Prometheus metrics endpoint
- Added Grafana dashboard + Prometheus scrape config
- Added Docker Compose stack and Dockerfile
- Added tests for config, ring, WAL, storage, versioning, and handlers
