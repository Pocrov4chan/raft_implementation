# raft

Five Python services. One shared JSON object. No external libraries.

A from-scratch implementation of the Raft consensus algorithm — leader
election, log replication, persistence, linearizable reads — written
against the Python 3.12 standard library and nothing else. The cluster
keeps a single JSON object consistent across five nodes; majority loss
is the only thing that can stop it.

```
$ curl -X PUT http://localhost:8001/data -d '{"alpha": 1}'
$ curl http://localhost:8003/data
{"data": {"alpha": 1}, "leader": "node2", "term": 4}
```

The write goes to whichever node you hit; the read comes back from a
different one; both reflect the same committed state.

---

## How it works

A cluster of five replicas. One is elected **leader** and accepts writes.
The other four are **followers** and forward any writes they receive to
the leader. If the leader stops sending heartbeats, a follower's election
timer expires (randomized 150–300 ms), it becomes a **candidate**,
increments its term, and asks the cluster to vote for it. Any candidate
that collects three of five votes becomes the new leader.

Writes are appended to the leader's log, replicated to followers, and
**committed** once a majority has stored them. Only then are they applied
to the JSON object and acknowledged to the client. Reads on followers are
proxied to the leader; reads on the leader complete a heartbeat round
before answering, so a deposed leader can't serve stale data.

Each replica persists its term, vote, and log to disk (fsync on every
mutation, opt-in via `RAFT_PERSIST_PATH`) so a crash doesn't break safety.

The whole thing is roughly 600 lines.

---

## Run it

```bash
uv sync
uv run python -m raft          # single node on :8000
```

Five-node cluster:

```bash
docker compose up -d           # nodes 8001..8005
```

Inspect the cluster:

```bash
for p in 8001 8002 8003 8004 8005; do
  curl -s localhost:$p/status | python3 -m json.tool
done
```

Write something, read it back from a different node:

```bash
curl -X PUT  localhost:8001/data -d '{"hello": "world"}'
curl         localhost:8004/data
```

Kill the leader and watch a new one get elected:

```bash
docker kill raft-main-node1-1   # whichever holds the leadership
sleep 1
curl localhost:8002/status | python3 -m json.tool
```

---

## HTTP

| Method | Path | What |
|--------|------|------|
| `GET`  | `/health` | Liveness probe |
| `GET`  | `/status` | Node id, role, term, leader, log length, commit index |
| `GET`  | `/data`   | Read the JSON object (proxied to leader, leadership confirmed) |
| `PUT`  | `/data`   | Merge the request body into the JSON object |
| `POST` | `/raft/request-vote`   | Internal — RequestVote RPC |
| `POST` | `/raft/append-entries` | Internal — AppendEntries RPC |

`PUT /data` blocks until the entry is committed by a majority. The reply
contains the post-commit state.

---

## Configuration

All knobs are environment variables.

| Variable | Default | Notes |
|----------|---------|-------|
| `RAFT_NODE_ID`                 | `node1`   | Unique id (used in vote tallies and logs) |
| `RAFT_HOST`                    | `0.0.0.0` | Bind address |
| `RAFT_PORT`                    | `8000`    | Bind port |
| `RAFT_SELF_URL`                | ``        | This node's URL as seen by peers |
| `RAFT_PEERS`                   | ``        | Comma-separated peer URLs (excluding self) |
| `RAFT_ELECTION_TIMEOUT_MIN_MS` | `150`     | Lower bound on the randomized election timeout |
| `RAFT_ELECTION_TIMEOUT_MAX_MS` | `300`     | Upper bound |
| `RAFT_HEARTBEAT_INTERVAL_MS`   | `50`      | Leader → follower heartbeat cadence |
| `RAFT_HTTP_TIMEOUT_S`          | `0.1`     | Per-RPC timeout |
| `RAFT_PERSIST_PATH`            | ``        | If set, term/vote/log are fsynced here on every change |

---

## Tests

```bash
uv run pytest tests/unit -v          # in-process, no network
uv run pytest tests/integration -v   # spawns 5 real subprocesses
uv run pytest -v                     # both
```

The integration suite covers leader election, replication, follower
proxying, leader failover, minority-can't-commit, and node rejoin
catch-up.

---

## Layout

```
raft/
  __main__.py    entrypoint:  python -m raft
  service.py     wires the HTTP server to the replica
  node.py        the replica — state machine, election, replication
  router.py      HTTP route handlers
  rpc.py         outbound peer RPC over HTTP + asyncio executor
  models.py      wire types: LogEntry, RequestVote*, AppendEntries*
  config.py      env-var-backed settings
```

The threading model is straightforward but worth a sentence: a
`ThreadingHTTPServer` accepts requests on worker threads; each handler
schedules its work on a single asyncio event loop running in a daemon
thread, via `run_coroutine_threadsafe`. All replica state lives behind
one `asyncio.Lock`, so handlers never race against the heartbeat loop.

---

## What's intentionally missing

- **Snapshots / log compaction.** The log grows forever. A real
  deployment would snapshot at some commit index and truncate.
- **Dynamic membership.** Cluster size is fixed at startup.
- **TLS / authentication.** RPCs are plain HTTP. Run on a trusted
  network, or add a sidecar.

These are deliberate omissions — the goal was a clean implementation of
the consensus core, not a production substrate.

---

## Dependencies

Runtime: nothing. The whole package imports `asyncio`, `dataclasses`,
`enum`, `http.server`, `json`, `os`, `random`, `threading`, `time`,
`typing`, and `urllib.request`.

Dev: `pytest`, `pytest-asyncio`, `ruff`.
