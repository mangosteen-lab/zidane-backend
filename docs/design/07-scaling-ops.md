# Zidane — Scaling, Reliability, Security & Operations

Requirements this document answers: *support many users, agents and tasks; handle a large
number of concurrent tasks without performance degradation; provide a secure and reliable
execution environment; recover from failures gracefully.*

---

## 1. Why the backend must be multi-replica (D2)

modric's `SoilSessionManager` is a plain in-process dict of WebSocket sessions. That is a hard
ceiling: one process owns the fleet, and restarting it disconnects every agent. Zidane splits
**connection ownership** (inherently pinned to one replica) from **scheduling authority**
(must be available to all).

### Redis as the coordination plane

| Key | Type | Contents | TTL |
|---|---|---|---|
| `agent:{agent_id}` | HASH | `capacity`, `in_flight`, `replica`, `labels_json`, `disabled`, `last_seen` | 90 s, refreshed by heartbeat |
| `agent:{agent_id}:slots` | SET | `command_id`s currently holding a slot | with the hash |
| `agents:online` | SET | all live agent ids | — |
| `agents:label:{k}={v}` | SET | agent ids carrying that label | maintained on register/label-change |
| `replica:{replica_id}` | pub/sub | commands routed to that replica's sockets | — |
| `cmd:{command_id}` | pub/sub | results routed back to the awaiting scheduler | — |
| `lease:{task_id}` | STRING | `replica_id` holding the task | 60 s, renewed every 20 s |
| `log:{task_id}` | STREAM | live log chunks, `MAXLEN ~ 10000` | 1 h after task end |
| `lock:leader:scheduler` | STRING | leader election for cron + reconciler | 10 s, renewed |
| `lock:concurrency:{org}:{group}` | STRING | workflow concurrency group | execution lifetime |

Mongo remains the durable record; Redis holds only what is live and reconstructible. **A total
Redis loss is survivable**: agents re-register within one heartbeat, rebuilding
`agents:online`, the label sets and the capacity counters (agents report their own
`in_flight`); leases expire and the reconciler recovers in-flight tasks from Mongo.

### Dispatch across replicas

```
scheduler (replica A) picks agent X, which is connected to replica B
  ├─ atomically claim a slot (Lua, see 03-scheduling §2)
  ├─ write the attempt to Mongo, take lease:{task_id} = A
  ├─ PUBLISH replica:B  {EXECUTE, command_id, ...}
  ├─ replica B forwards it over its local WS to agent X
  └─ results arrive at B, which PUBLISHes cmd:{command_id}; A resolves and folds
     the outputs into execution state
```

Replica A holds no socket to X and needs none. Log chunks land on B, which writes them to
`log:{task_id}` and the log store; any replica can serve the SSE tail from that stream. This
is what makes the browser's live view independent of which replica the agent happens to hold.

---

## 2. Scale targets and the bottlenecks that matter

Design point: **10 000 agents, 100 000 tasks/day, 2 000 concurrent tasks.**

| Concern | Approach |
|---|---|
| WebSocket fan-out | ~2 500 agents/replica at 15 s heartbeats ≈ 170 msg/s/replica. Four replicas cover the target with headroom |
| Placement query cost | Never scan all agents. Intersect `agents:label:{k}={v}` sets in Redis, then filter by free capacity — O(smallest set) |
| Log write volume | Agent-side batching (8 KB / 250 ms); chunks go to a Redis Stream and are flushed to the log store in ~1 MB blocks, not per chunk |
| Mongo write amplification | Task status transitions are single-field `$set`s. Log content **never** touches Mongo — modric's 16 MB document cap is a real limit, and Zidane avoids it structurally |
| Execution state contention | Per-execution `asyncio.Lock` on the owning replica, plus an optimistic `version` field on the document — concurrent steps writing state are serialised without a distributed lock |
| Hot org starving others | Per-org `max_concurrent_executions`; the dispatch queue is round-robin across orgs, not FIFO |
| SSE connection count | SSE is cheap (one response stream); tails are served from Redis, so no per-viewer state on the agent path |

### Backpressure

If the dispatch queue exceeds a high-water mark, new executions stay `QUEUED` and the API
returns `202` with a queue position rather than failing. Degradation is visible and ordered,
not a cliff.

---

## 3. Failure recovery (D3)

### The reconciler

The leader replica runs a reconciliation pass every 15 s:

```
1. tasks in RUNNING/SCHEDULED whose lease:{task_id} is gone
       -> the owning replica died. Is the agent still online?
          yes -> re-adopt: take the lease, re-subscribe to cmd:{command_id}
                 (the agent is still running the work; its result is still coming)
          no  -> mark LOST, release the slot, apply the step's retry policy
2. executions RUNNING with no non-terminal tasks and no ready steps
       -> finalize (a crash between "last task done" and "execution finished")
3. agent hashes with no heartbeat past TTL
       -> mark OFFLINE, fail/LOSE their in-flight tasks, release their slots
4. slots held by command_ids with no corresponding non-terminal task
       -> leaked capacity; release
5. schedules whose next_fire_at is in the past
       -> apply misfire_policy
```

Step 1's re-adopt branch is the important one: a backend deploy must not kill a two-hour build
that is running perfectly well on an agent. The agent knows nothing about which replica owns
it, so a rolling restart is transparent.

### Recovery matrix

| Failure | Blast radius | Recovery |
|---|---|---|
| One backend replica dies | Its agents disconnect and reconnect elsewhere; its leases expire | Reconciler re-adopts in-flight tasks within ~60 s. No task loss |
| Rolling deploy | All agents reconnect over the drain window | Agents reconnect with backoff + jitter; in-flight work continues and results replay via `RESUME` |
| Mongo unavailable | No new executions; running tasks continue | Status writes buffer in Redis and replay; API returns 503 on writes |
| Redis unavailable | No dispatch; existing tasks run to completion | Agents buffer results in the journal; on Redis recovery, state rebuilds from heartbeats |
| Agent crashes | Its tasks only | Heartbeat miss → LOST → retry per policy |
| Agent host reboots | Its tasks only | Journal replays finished results; `phase: started` entries with a dead PID report LOST |
| Log store unavailable | Logs delayed | Chunks buffer in the Redis Stream; the task is **not** failed for a log-store outage |

### Graceful shutdown

On `SIGTERM`: stop accepting new dispatch, release the leader lock, send `DRAIN` hints so
agents prepare to reconnect, renew leases for in-flight tasks up to a grace window, then close
sockets. Agents reconnect to another replica; the reconciler re-adopts anything still open.

---

## 4. Log management

```python
class LogStore(Protocol):
    async def append(self, task_id: str, seq: int, data: str) -> None: ...
    async def read(self, task_id: str, offset: int = 0, limit: int | None = None) -> str: ...
    async def tail(self, task_id: str, lines: int) -> str: ...
    async def search(self, task_id: str, pattern: str, context: int = 3) -> list[Match]: ...
    async def finalize(self, task_id: str) -> LogRef: ...
    async def delete(self, task_id: str) -> None: ...
```

Implementations: `DiskLogStore` (default, `logs/exec/<execution_id>/<task_index>.log`),
`S3LogStore`, `GCSLogStore`, `AzureBlobLogStore`. Object-store backends write **during** the
run in ~1 MB parts (multipart upload) rather than only at the end, so a lost replica does not
lose an hour of output.

Live tail is always Redis (`XADD` / `XREAD BLOCK`), independent of the durable store — so a
tail works identically whether logs land on disk or in S3.

`finalize()` gzips and records `log_ref` on the task. Retention runs nightly against
`org.settings.log_retention_days` and deletes both the object and the `log_ref`; the task
record itself is kept, so the execution history stays intact after its logs age out.

---

## 5. Security

### Secrets (D7)

Envelope encryption: a per-org **DEK** (AES-256-GCM) wraps every secret value; the DEK is
wrapped by a **KEK** from `ZIDANE_MASTER_KEY` (env) or a KMS (`aws-kms`, `gcp-kms`, `vault`).
Stored ciphertext carries `{v, dek_id, ct, nonce}` so key rotation is a re-wrap of DEKs, not a
re-encryption of every value.

The defence is layered, because any single layer will eventually be bypassed by a script that
prints its environment:

1. Secret values are **never** written to execution state or to a task's `rendered` record
   (`env_keys` only).
2. They are never returned by any read API, for any role.
3. They are never included in an LLM prompt.
4. They are transmitted to the agent in a separate `secret_env` field over TLS.
5. **The agent redacts them from every log chunk before it leaves the host** — the `redact`
   list is matched against stdout/stderr and replaced with `***`. This is the layer that
   catches `set -x`, `env`, and a stack trace that happens to include a token.
6. The backend re-scans chunks for known secret values as a defence in depth against an
   out-of-date agent.

### Agent execution isolation

The agent runs as a dedicated non-root system user (`zidane`). Each task gets a fresh
`$ZIDANE_WORKDIR` under the agent directory, removed after the run (ephemeral targets).
Optional per-org hardening: run tasks in a container with a CPU/memory cap and a read-only
root filesystem. The agent refuses to run if it detects it was started as `root` unless
`allow_root = true` is explicit in `config.ini` — a deliberate speed bump.

### Transport and authentication

TLS everywhere; the agent pins the backend's certificate chain and refuses plaintext `ws://`
outside `localhost`. User tokens are stored hashed and are shown exactly once. Session tokens
are short-lived JWTs rotated on every reconnect. Rate limits: login `10/min/IP`, agent
registration `60/min/token`, API `600/min/user`.

### Audit

Every mutation, every LLM-initiated action, and every ad-hoc `run_command_on_agent` lands in
`audit_log` with actor, target, before/after content hashes and source IP. The chat agent's
`full_access` mode is audit-logged identically to the gated path — the mode changes whether a
human approves, never whether the action is recorded.

### Threat notes

- **A compromised agent** can only see the tasks dispatched to it and the config-map keys
  those tasks bind. `label_constraints` on the registration token stop it from claiming labels
  that would attract other work.
- **A compromised user token** can register agents but cannot read secrets or call the
  management API — its scope is `agent:register` only.
- **LLM prompt injection via hub content** is contained by the compiler's `allowed_scripts`
  whitelist and the approval gate: a malicious `SKILL.md` cannot cause a script outside the
  whitelist to run, and cannot skip human review in `strict` mode.

---

## 6. Observability

**Metrics** (Prometheus at `/metrics`, authenticated — the fleet series are scoped to the
caller's org because each account is a tenant; scrape with a user token per account):

```
zidane_agents_total{status,org}
zidane_agent_capacity_used_ratio{agent}
zidane_tasks_total{status,org}
zidane_task_queue_depth{org}
zidane_task_dispatch_latency_seconds        # queued -> COMMAND_ACCEPTED (histogram)
zidane_task_duration_seconds{workflow,step}
zidane_execution_duration_seconds{workflow}
zidane_unschedulable_tasks{selector}        # the starvation alarm
zidane_log_bytes_total{store}
zidane_llm_tokens_total{provider,model,kind}
zidane_ws_reconnects_total{agent}
zidane_reconciler_actions_total{action}
```

**Alerts worth having on day one:** `unschedulable_tasks > 0 for 10m` (a label typo or a
missing agent class — the most common real-world breakage); `dispatch_latency p99 > 30s`;
`reconciler_actions{action="lost"}` spiking (fleet instability); `agent_capacity_used_ratio
== 1 for 15m` across a label class (under-provisioned).

**Tracing:** OpenTelemetry spans from API request → execution → task → command, with the
trace id propagated to the agent and stamped into the log header, so one id links a browser
click to a line of script output.

**Structured logs:** JSON, always carrying `org_id`, `execution_id`, `task_id`, `agent_id`
when in scope.

---

## 7. Deployment

```yaml
# docker-compose (development)
services:
  mongo:    {image: mongo:7}
  redis:    {image: redis:7-alpine}
  backend:  {build: ./zidane-backend, ports: ["17001:17001"], deploy: {replicas: 2}}
  web:      {build: ./zidane-web, ports: ["17000:80"]}
```

Production: Kubernetes. The backend is stateless apart from its WebSocket connections, so it
scales on a Deployment behind a Service with **session affinity irrelevant** — agents may land
anywhere. Ingress needs WebSocket upgrade and a read timeout above the heartbeat interval.
Mongo as a replica set, Redis with Sentinel or a managed equivalent, log store on S3/GCS/Azure.

Key environment variables:

```
ZIDANE_MONGO_URI, ZIDANE_MONGO_DB, ZIDANE_MONGO_USERNAME/PASSWORD/AUTH_SOURCE
ZIDANE_REDIS_URL, ZIDANE_REDIS_USERNAME/PASSWORD/DB
ZIDANE_MASTER_KEY | ZIDANE_KMS_PROVIDER + ZIDANE_KMS_KEY_ID
ZIDANE_LOG_STORE=disk|s3|gcs|azure   (+ per-store settings)
ZIDANE_JWT_SECRET, ZIDANE_PUBLIC_URL, ZIDANE_AGENT_WSS_URL
ZIDANE_REPLICA_ID            # defaults to the pod name / hostname
```

Following modric's testing convention, Mongo and Redis are **optional**: every repository
degrades to in-memory when the client is `None`, so the unit suite runs with no
infrastructure. Integration tests spin both up via testcontainers.

---

## 8. Agent self-upgrade

1. The agent reports `agent_version` + `upgrade_channel` at register and each heartbeat.
2. The backend compares against `/agent-releases/latest?channel=` and pushes
   `UPGRADE_AVAILABLE {artifact_url, sha256, version, forced}` when the agent is behind and
   `auto_upgrade` is on — or immediately when an admin clicks **Upgrade**.
3. The agent replies `UPGRADE_DEFERRED` while tasks are in flight, finishes them, then
   `UPGRADE_STARTED`: download → verify sha256 → install into a **new versioned directory** →
   flip a `current` symlink → `UPGRADE_RESTARTING` → restart the service.
4. On failure to re-register within a timeout, the launcher rolls the symlink back to the
   previous version and reports `UPGRADE_FAILED` with the reason, which the UI shows on the
   agent's row.
5. **Containers do not self-upgrade** — they roll the image. The backend marks
   `container: true` agents and the UI disables the in-app button for them.

The versioned-directory-plus-symlink layout is what makes the rollback real, rather than
hoping an in-place overwrite succeeded.
