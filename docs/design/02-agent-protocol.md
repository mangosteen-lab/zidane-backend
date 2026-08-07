# Zidane — Agent Protocol (`/ws/agent`)

Transport: a single persistent **WebSocket**, agent → backend (outbound only, so agents
behind NAT/firewalls need no inbound rules). All frames are JSON text with a `type` field.

> **Lockstep rule.** This document is the contract between `zidane-backend/app/ws/agent_ws.py`
> and `zidane-agent/app/ws/client.py`. Any change lands in both repos in the same PR, and
> bumps `PROTOCOL_VERSION`.

`PROTOCOL_VERSION = 1`. The backend rejects agents below `MIN_AGENT_PROTOCOL` with
`UPGRADE_REQUIRED`.

---

## 1. Connection lifecycle

```
agent                                     backend
  │  connect wss://.../ws/agent               │
  │─────────────────────────────────────────► │
  │  REGISTER {api_key | session_token, ...}  │
  │─────────────────────────────────────────► │
  │                     REGISTERED {agent_id, session_token, heartbeat_interval}
  │ ◄─────────────────────────────────────────│
  │  RESUME {unacked: [{command_id, result}]} │   ← durable journal replay (D4)
  │─────────────────────────────────────────► │
  │                     ACK {command_ids: []} │
  │ ◄─────────────────────────────────────────│
  │                                            │
  │ ◄──── PING ─── / ──── PONG ────────────►  │   every heartbeat_interval
  │                                            │
  │ ◄──── EXECUTE {command_id, ...}            │
  │  COMMAND_ACCEPTED / COMMAND_REJECTED ────► │
  │  COMMAND_STARTED ────────────────────────► │
  │  LOG_CHUNK  (×N, streamed) ──────────────► │
  │  COMMAND_DONE {exit_code, outputs} ──────► │
  │ ◄──── ACK {command_ids:[...]}              │   ← agent may drop it from the journal
```

### Authentication

Two credentials, exactly as modric:

1. **`api_key`** — the long-lived **user token** (`user_tokens.token_hash` lookup). Used on
   first registration. The backend mints an `agent_id`.
2. **`session_token`** — a short-lived JWT (`{agent_id, org_id, owner, exp}`, TTL 24 h) issued
   at every REGISTER. The agent persists it and prefers it on reconnect, so the long-lived
   key is exercised rarely.

If the session token is expired or invalid, the agent falls back to `api_key`. If both fail,
the backend replies `ERROR` and closes.

**Zidane addition:** if the user token carries `label_constraints`, the backend intersects
them with the labels the agent claims and rejects registration on conflict — a leaked token
cannot register a fake `gpu=a100` agent to capture that queue.

---

## 2. Agent → backend messages

### `REGISTER`
```jsonc
{
  "type": "REGISTER",
  "protocol_version": 1,
  "agent_version": "1.4.2", "version_code": 10402, "commit": "abc1234",
  "api_key": "zdn_...",            // or
  "session_token": "eyJ...",
  "name": "build-linux-01",
  "hostname": "ip-10-0-1-7", "ip": "10.0.1.7",
  "os": "linux", "arch": "x86_64", "container": false,
  "capacity": 4,
  "labels": {"os": "linux", "template": "LINUX_ABA"},
  "machine_version": 2026080601,
  "auto_upgrade": true, "upgrade_channel": "stable",
  "cpu_percent": 12.4, "memory_percent": 41.0, "disk_percent": 63.2,
  "in_flight": ["command_id", ...]    // commands the agent believes are still running
}
```

`in_flight` lets the backend reconcile after a network partition: any task the backend thinks
is RUNNING on this agent but that is *absent* here is immediately marked `LOST` rather than
waiting out the lease.

### `RESUME`
Sent immediately after `REGISTERED`, only if the journal is non-empty.
```jsonc
{"type": "RESUME", "agent_id": "uuid",
 "unacked": [{"command_id": "uuid", "result": { /* a full COMMAND_DONE payload */ }}]}
```
The backend applies each result idempotently (state transitions on a task attempt are
keyed by `command_id` and are no-ops if already terminal) and replies `ACK`.

### `PONG`
```jsonc
{"type": "PONG", "agent_id": "uuid", "ts": 0.0,
 "cpu_percent": 12.4, "memory_percent": 41.0, "disk_percent": 63.2,
 "machine_version": 2026080601,
 "in_flight": 2, "capacity": 4}
```
Carrying `in_flight`/`capacity` on every heartbeat makes the Redis capacity counter
**self-healing**: the agent is the source of truth and the backend reconciles drift
(see [03-scheduling](03-scheduling.md) §4).

### `COMMAND_ACCEPTED` / `COMMAND_REJECTED`
```jsonc
{"type": "COMMAND_ACCEPTED", "agent_id": "uuid", "command_id": "uuid"}
{"type": "COMMAND_REJECTED", "agent_id": "uuid", "command_id": "uuid",
 "reason": "at capacity" | "unsupported script_type" | "workdir unavailable"}
```
`COMMAND_ACCEPTED` is new vs. modric and matters: it separates *"the agent has the work"*
from *"the process started"*, so a rejected dispatch can be re-scheduled onto another agent
instantly instead of burning the step's timeout.

### `COMMAND_STARTED`
```jsonc
{"type": "COMMAND_STARTED", "agent_id": "uuid", "command_id": "uuid",
 "pid": 41233, "started_at": 0.0, "workdir": "/opt/zidane/work/<command_id>"}
```

### `LOG_CHUNK`
```jsonc
{"type": "LOG_CHUNK", "agent_id": "uuid", "command_id": "uuid",
 "seq": 17,                       // monotonic per command; backend orders/dedupes by it
 "stream": "stdout|stderr",
 "data": "…text…",                // already redacted, already UTF-8
 "eof": false}
```

Flow control: the agent batches by **8 KB or 250 ms, whichever first**, and stops sending
once `seq - last_acked_seq > 256`, resuming on the next `ACK`. Prevents one chatty task from
starving the socket.

### `COMMAND_DONE`
```jsonc
{"type": "COMMAND_DONE", "agent_id": "uuid", "command_id": "uuid",
 "status": "COMPLETED|FAILED|TERMINATED",
 "exit_code": 0,
 "started_at": 0.0, "finished_at": 0.0,
 "outputs": {"ARTIFACT_URL": "https://..."},   // harvested @zidane:set markers
 "notify": ["line", ...],                      // harvested @zidane:notify markers
 "artifacts": [{"name": "report.html", "path": "...", "bytes": 1024}],
 "error": "",
 "log_bytes": 40213, "last_seq": 812}
```

### Other replies
`AGENT_LOG`, `MACHINE_VERSION_UPDATED|REJECTED`, `CONFIG_UPDATED|REJECTED`,
`AGENT_RESTARTING`, `UPGRADE_DEFERRED|PENDING|STARTED|RESTARTING|FAILED|SKIPPED`,
`DEREGISTER`, `ERROR` — semantics identical to modric's Soil protocol.

---

## 3. Backend → agent messages

### `REGISTERED`
```jsonc
{"type": "REGISTERED", "agent_id": "uuid", "session_token": "eyJ...",
 "heartbeat_interval": 15, "protocol_version": 1,
 "server_time": 0.0,
 "effective_labels": {"os": "linux"},   // post-constraint; the agent logs a warning on diff
 "effective_capacity": 4}               // an admin may have lowered it in the UI
```

### `EXECUTE`
```jsonc
{
  "type": "EXECUTE", "command_id": "uuid",
  "execution_id": "uuid", "task_id": "uuid", "task_index": 0,
  "script_type": 2,
  "script_content": "…already substituted…",
  "args": ["--verbose"],
  "env": {"BRANCH": "main", "JOB_ID": "…", "ITEM": "…"},
  "secret_env": {"S3_TOKEN": "…"},       // merged into env by the agent, never logged
  "redact": ["…secret value 1…", "…secret value 2…"],   // scrubbed from every LOG_CHUNK
  "workdir_mode": "ephemeral|sticky",     // sticky targets reuse a per-execution workdir
  "workdir_key": "exec-<execution_id>",
  "timeout": 1800,
  "marker_prefix": "@zidane:"
}
```

`secret_env` is transmitted separately from `env` so the agent can (a) merge it into the child
process environment and (b) register every value in the redaction table without the backend
having to enumerate which env vars are sensitive. `redact` additionally covers secrets that
reach the script by other routes (e.g. embedded in a substituted `script_content`).

### `KILL`
```jsonc
{"type": "KILL", "command_id": "uuid", "grace_seconds": 10}
```
Agent sends SIGTERM to the process group, waits `grace_seconds`, then SIGKILL
(`taskkill /T /F` on Windows). Replies `COMMAND_DONE` with `status: TERMINATED`.

### `ACK`
```jsonc
{"type": "ACK", "command_ids": ["uuid"], "log_seq": {"uuid": 812}}
```
Two jobs: releases journal entries, and releases the agent's log-chunk send window.

### Management pushes
| Type | Payload | Effect |
|---|---|---|
| `SET_CAPACITY` | `{capacity}` | Agent updates `config.ini`, replies `CONFIG_UPDATED` |
| `SET_LABELS` | `{labels}` | Same |
| `SET_CONFIG` | `{keys: {...}}` | Rewrites non-`[backend]` config keys, restarts |
| `SET_MACHINE_VERSION` | `{machine_version}` | Persists; agent owns the value |
| `DRAIN` | `{drain: true|false}` | Stop accepting new work; finish in-flight |
| `UPGRADE_AVAILABLE` | `{artifact_url, sha256, version, forced}` | Self-upgrade + restart |
| `GET_AGENT_LOG` | `{request_id, name: "agent"|"upgrade"}` | Replies `AGENT_LOG` |
| `PING` | `{ts}` | Replies `PONG` |

---

## 4. Script→engine markers

Printed by the script on **stdout**, harvested by the **agent** (not the backend — this is a
change from modric, where markers were parsed out of the on-disk log server-side). Parsing at
the agent means markers work identically regardless of log store, and the values arrive
structured in `COMMAND_DONE` instead of being re-scraped.

| Marker | Effect |
|---|---|
| `@zidane:set KEY=VALUE` | Sets `KEY` in execution state (routed via the step's `output_mapping`) |
| `@zidane:notify TEXT` | Appends a line to the execution's `notify_message` |
| `@zidane:progress PCT [TEXT]` | Updates the task's progress for the live UI |
| `@zidane:artifact PATH [NAME]` | Registers a produced file for later upload/retrieval |

Rules: the marker must be the whole line; `VALUE` may not contain a newline (use base64 for
blobs); a marker line is still written to the log verbatim so the run is auditable.

---

## 5. Runtime built-ins injected into `env`

| Variable | Meaning |
|---|---|
| `ZIDANE_EXECUTION_ID`, `ZIDANE_TASK_ID`, `ZIDANE_TASK_INDEX`, `ZIDANE_ATTEMPT` | Identity |
| `ZIDANE_STEP_NAME`, `ZIDANE_WORKFLOW_NAME` | Provenance |
| `AGENT_ID`, `AGENT_NAME`, `AGENT_IP`, `AGENT_HOSTNAME`, `AGENT_VERSION`, `MACHINE_VERSION` | This agent |
| `TARGET_<name>_IP` / `_HOSTNAME` / `_ID` / `_VERSION` | Every **sticky** target's reserved agent — how a step talks to its peers |
| `ITEM`, `ITEM_INDEX` | Inside `for_each` |
| `ExecuteStatus`, `NotifyMessage` | Populated for notification steps only |
| `ZIDANE_WORKDIR` | The task's working directory |

Modric exposed `MACHINE_<idx>_IP` by positional index; Zidane uses the **target name**
(`TARGET_BUILDER_IP`), which survives reordering the targets list.

---

## 6. Agent-side durability (D4)

The agent keeps a journal at `<agent_dir>/state/journal/<command_id>.json`:

```jsonc
{"command_id": "uuid", "phase": "accepted|started|done",
 "result": { /* COMMAND_DONE payload, present once phase == done */ },
 "log_offset": 40213}
```

- Written **before** `COMMAND_ACCEPTED` and updated at each phase.
- The full log is spooled to `<agent_dir>/state/logs/<command_id>.log` so chunks can be
  re-streamed from `last_acked_seq` after a reconnect.
- Removed only on `ACK`.
- On startup, any `phase: done` entry is replayed via `RESUME`; any `phase: started` entry
  whose PID is gone becomes `status: LOST` and is reported the same way.

This is the piece that makes "recover from failures gracefully" true for the agent side.
Modric's orphaned-future map achieves the same thing only while the backend process lives.

---

## 7. Failure semantics summary

| Failure | Detection | Result |
|---|---|---|
| Agent process dies mid-task | Heartbeat miss ×3, or `in_flight` mismatch on re-REGISTER | Task → `LOST`, retried per `step.retry` |
| Network partition, agent survives | Reconnect + `RESUME` | Result delivered late, applied idempotently |
| Backend replica dies | Redis lease TTL expiry | Reconciler re-queues or fails the task ([07](07-scaling-ops.md) §3) |
| Agent at capacity | `COMMAND_REJECTED` | Immediate re-dispatch to another matching agent |
| Script exceeds `timeout` | Agent-side timer | `KILL` semantics, `status: TERMINATED`, `error` set |
| Log store unavailable | Write error | Chunks buffered in Redis Stream; task not failed |
