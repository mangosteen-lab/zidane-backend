# Zidane — Architecture Overview

> Cross-repo design spec. Canonical location: `zidane-backend/docs/design/`.
> Companion docs: [01-data-model](01-data-model.md), [02-agent-protocol](02-agent-protocol.md),
> [03-scheduling](03-scheduling.md), [04-hub-sync](04-hub-sync.md), [05-skills-llm](05-skills-llm.md),
> [06-api](06-api.md), [07-scaling-ops](07-scaling-ops.md).

## 1. What Zidane is

A centralized service to **create, manage, trigger and monitor tasks** across a fleet of
machines and containers. A user installs the **zidane-agent** on a host, the agent registers
with the backend carrying `key=value` labels and a concurrency **capacity**, and the backend
dispatches work to agents whose labels satisfy a step's requirements and that have a free slot.

The end goal: a user describes work in natural language, the LLM turns it into an executable
**skill** or **workflow**, and the user watches it run in real time.

## 2. Repos

| Repo | Contents | Stack |
|---|---|---|
| `zidane-backend` | API, scheduler, agent gateway, hub sync, LLM orchestration | Python 3.12 / FastAPI / Motor / Redis |
| `zidane-agent` | Worker: register, execute, stream logs, heartbeat, self-upgrade | Python 3.12, packaged as a wheel + installers |
| `zidane-web` | Web UI incl. LLM chat, workflow canvas, live execution view | React / Vite / TypeScript |
| `zidane-hubs` | The **official** hub — shared scripts/skills/workflows/configmaps/schedulers | Git repo, YAML + Markdown |
| `mstr-zidane-hubs` | MicroStrategy's private hub (an instance of the hub contract) | Git repo, YAML + Markdown |

Stack mirrors `modric` deliberately: the WebSocket dispatch model, the `${VAR}` substitution
contract, the git-authoritative config-map import, and the approval-gated chat agent are all
proven there and port directly.

### Port assignments

| Port | Component | Notes |
|---|---|---|
| **17000** | `zidane-web` | Dev server / container HTTP port |
| **17001** | `zidane-backend` | HTTP API **and** `/ws/agent` on the same listener |
| **17002** | `zidane-agent` | Local REST API, loopback only — **reserved, not implemented** ([07](07-scaling-ops.md) §8) |
| 17091 | E2E harness | The backend the E2E starts, kept off 17001 so it cannot collide with a running dev server |

Agents dial *out* to 17001; nothing listens on an agent host except the loopback API at
17002 once it exists.

## 3. Resource ownership model

Two distinct planes, and this split drives the whole data model:

**Hub-managed** — definitions live in git, are shared, and are *content-addressed by name*:

- **Script** — an executable file (`py`, `sh`, `bat`, `ps1`, `rb`, `pl`).
- **Skill** — a Markdown file describing a task; the LLM compiles it to scripts.
- **Workflow** — a YAML/JSON graph of steps (each step runs a script or a skill), with
  conditions, loops (`for_each`) and parallel execution.
- **Config-Map** — key/value config. `normal` values round-trip through git;
  `secret` values **never leave the backend** (git carries only the key + a placeholder).
- **Scheduler** — cron/interval triggers that launch workflows.

**User-managed** — per-tenant state in MongoDB:

- **User** (email + password, roles), **User-Token** (agent registration credential),
  **LLM-Configuration** (provider, model, API key), **Agent** (registered host),
  **Hub** (a GitHub repo the user attached; multiple allowed, official hub always present).

### Consequence: resolution and precedence

A workflow step referencing `build.py` must resolve deterministically. Every hub-managed record
carries `(hub_id, name)` as its natural key. References may be:

- **Qualified** — `mstr/scripts/build.py` → exactly that hub. Always preferred in generated code.
- **Bare** — `build.py` → resolved against the user's hub list in **priority order**
  (user hubs by their configured `priority`, official hub last). The resolved `hub_id` is
  **frozen into the execution record** at launch, so a later hub reorder cannot silently
  change what a scheduled workflow runs.

## 4. Component map (backend)

```
                 ┌──────────────┐
   Browser ──────┤  zidane-web  │
                 └──────┬───────┘
                    HTTPS│SSE
              ┌──────────▼───────────────────────────────────┐
              │             zidane-backend (N replicas)      │
              │  api/      auth, users, agents, workflows,   │
              │            executions, hubs, chat (SSE)      │
              │  core/     scheduler, dispatcher, skill      │
              │            compiler, hub sync, log store     │
              │  ws/       /ws/agent  gateway                │
              └───┬──────────────┬───────────────┬───────────┘
                  │              │               │
            ┌─────▼─────┐  ┌─────▼─────┐   ┌─────▼─────┐
            │  MongoDB  │  │   Redis   │   │ Log store │
            │ durable   │  │ registry, │   │ disk/s3/  │
            │  state    │  │ leases,   │   │ gcs/azure │
            │           │  │ log tail, │   └───────────┘
            │           │  │ pub/sub   │
            └───────────┘  └───────────┘
                  ▲
             WSS  │  /ws/agent
        ┌─────────┴──────────┬───────────────┐
   ┌────▼────┐          ┌────▼────┐     ┌────▼────┐
   │ agent A │          │ agent B │     │ agent C │
   │ cap 4   │          │ cap 10  │     │ cap 1   │
   │ os=linux│          │ os=win  │     │ gpu=a100│
   └─────────┘          └─────────┘     └─────────┘
```

Backend modules:

| Module | Responsibility |
|---|---|
| **User Management** | Auth (argon2 + JWT), roles/RBAC, user tokens |
| **Agent Management** | Registration, heartbeat, labels & capacity edits, drain/remove, self-upgrade push |
| **Task Management** | Queue → schedule → dispatch → collect status/logs; retry, cancel, recovery |
| **LLM Management** | Per-user provider/model/key; skill compilation; chat agent |
| **Hub Management** | Import/export scripts, skills, workflows, config-maps, schedulers |
| **Scheduler** | Cron/interval → workflow executions, with misfire policy |
| **Log Management** | Live tail + durable storage (disk default, pluggable), retention |

## 5. What Zidane changes vs. modric

These are the deliberate divergences. Each is justified by a scaling, correctness or UX
requirement that modric does not meet.

| # | modric today | Zidane | Why |
|---|---|---|---|
| **D1** | Job reserves whole machines; **at most one step per machine** | **Slot-based capacity.** Agent advertises `capacity=N`; steps claim one slot each. A workflow may still declare a **sticky target** to pin an agent across steps when filesystem continuity matters | The spec defines capacity as *max concurrent tasks*. Exclusive reservation wastes a `capacity=10` box on one step |
| **D2** | `SoilSessionManager` is an in-process dict — single replica only | **Redis-backed agent registry + affinity routing.** Any replica can dispatch to any agent via pub/sub to the owning replica | Horizontal scale; a backend restart must not strand the fleet |
| **D3** | In-flight command futures are in-memory; a crash loses them | **Task leases in Redis + durable task state in Mongo.** A leader-elected reconciler recovers expired leases | "Recover from failures gracefully" is a stated requirement |
| **D4** | Agent re-delivers results only if the process survived | **Agent-side durable journal.** Finished-but-unacked results are re-sent on reconnect; backend dedupes on `command_id` | At-least-once delivery across agent restarts |
| **D5** | No skill concept | **Skill = Markdown → compiled plan, cached by content hash.** LLM runs at *compile* time, not every execution | Reproducibility and cost. Re-invoking an LLM per run is non-deterministic and expensive |
| **D6** | One GitHub config per user | **Multiple hubs, priority-ordered, official hub always available**; resolved `hub_id` frozen at launch | Stated requirement; prevents silent drift |
| **D7** | Secrets kept out of state, but a script echoing one still lands in the log | **Envelope encryption at rest + agent-side log redaction** of known secret values | "Should be hidden in the log" is explicit |
| **D8** | Logs on local disk, tail in process memory | **`LogStore` interface** (disk/s3/gcs/azure) + Redis Stream for cross-replica live tail | Stated requirement; SSE must work from any replica |
| **D9** | Owner field only | **Org + RBAC roles** (owner/admin/operator/viewer) | "Role-based access control" is explicit |

## 6. Concepts carried over unchanged

Do not redesign these — they work:

- **`${KEY}` substitution at dispatch** from execution state + runtime built-ins, with
  `input_mapping` (`'{{KEY}}'` from state vs `' literal'` space-prefixed) and `output_mapping`.
- **Script→engine markers on stdout**, harvested from the log: `@zidane:set K=V`,
  `@zidane:notify TEXT` (plus new `@zidane:progress`, `@zidane:artifact` — see
  [02-agent-protocol](02-agent-protocol.md)).
- **Ordering contract**: a step consuming another step's output **must** declare `depends_on`.
  Parallelism means implicit ordering no longer saves you.
- **Conditions**: truthy/falsy or `==`/`!=` after substitution; falsy → step `SKIPPED`.
- **`for_each`** fans a step over a list, item exposed as `${ITEM}`.
- **Git-authoritative key structure, backend-authoritative secret values** for config-maps.
- **Round-trip filenames** — every imported record remembers `source_filename` and exports
  back to that exact path, so a name whose slug differs from its filename does not spawn a
  duplicate on every export.
- **Approval-gated chat agent** with a change preview per state-changing tool.

## 7. Execution vocabulary

To keep the terms unambiguous across repos:

- **Workflow** — the stored definition (a graph of steps).
- **Execution** — one run of a workflow. Has an id, inputs, state, status.
- **Task** — one step of one execution dispatched to one agent. Unit of scheduling,
  logging and retry. `for_each` expands into N tasks.
- **Command** — the wire-level EXECUTE sent to an agent. 1:1 with a task attempt;
  a retry creates a new command id under the same task.

Status enums are shared by executions and tasks:
`QUEUED → SCHEDULED → RUNNING → COMPLETED | FAILED | TERMINATED | SKIPPED | LOST`.

## 8. Build order and current state

All nine phases are implemented.

1. ✅ **Backend skeleton** — infra with in-memory degradation, auth, users, tokens.
2. ✅ **Agent gateway** — `/ws/agent`, registry, heartbeat, labels/capacity.
3. ✅ **Agent** — execute, stream, journal, redaction, self-upgrade, installers.
4. ✅ **Scripts + workflows + execution engine** — dependency-driven concurrent scheduler,
   step retry, execution retry, notifications.
5. ✅ **Config-maps + secrets + redaction** — envelope encryption at rest.
6. ✅ **Hubs** — git import/export, multi-hub resolution, GitHub + folder providers,
   HMAC-verified push webhook.
7. ✅ **Skills + compiler + LLM chat** — content-hash plan cache, validation gauntlet,
   approval gate, approval-gated chat agent.
8. ✅ **Schedulers** — cron/interval triggers, misfire policy, preview.
9. ✅ **Web UI** — agents, workflows, live executions with streaming logs, hubs,
   schedules, skills/plans, assistant.

Plus the scaling and reliability work: **D2** (Redis registry with an atomic Lua slot
claim and cross-replica dispatch over pub/sub) and **D3** (task leases, leader election
and a reconciler that re-adopts still-running work rather than killing it).

Plus an append-only **audit log**: middleware records every mutating request (action
derived from the route template, actor, target, outcome, source IP), and the chat agent
records every state-changing tool call as `actor_kind: llm` still attributed to the
initiating human.

`make check` runs lint, 183 unit tests and the end-to-end demo — a real backend, two real
agent processes over a real WebSocket, a sticky build step, a fanned-out test step, secret
redaction and a full hub round trip.

Retention runs inside the reconciler's leader-elected pass on an hourly guard: task logs
and audit rows age out per-org, execution history survives its logs, and a running
execution is never swept.

`make check-all` adds the **integration suite**: 35 tests against real MongoDB and Redis
from `docker compose` (`make infra-up`). It covers Mongo query operators and unique
indexes, the Lua slot claim under genuine concurrency across three registries, pub/sub
routing between independent connections, TTL-driven lease expiry, and a full workflow
executed by one replica on an agent whose socket a *different* replica holds.

### Deliberate limitations

Recorded here so a gap is never mistaken for a bug.

| Item | Note |
|---|---|
| Scale targets in [07](07-scaling-ops.md) §2 | Design figures, not measurements. Correctness is now proven against real Mongo and Redis; **throughput is not** — nothing has been load-tested |
| Multi-node Redis | Tested against a single real Redis. Sentinel/Cluster topologies, failover behaviour and network partitions are unexercised |
| Object log stores | S3/GCS/Azure implement the protocol but need their SDKs installed and have no integration test; disk is the tested path |
| Dynamic skills (`mode: dynamic`) | Parsed and stored; the runtime agentic loop is not built — only `mode: compiled` dispatches |
| Workflow canvas | The web editor is a validated JSON/YAML pane, not drag-and-drop |
| KMS backends | Envelope encryption uses `ZIDANE_MASTER_KEY`; `aws-kms`/`gcp-kms`/`vault` wrapping is not implemented |
