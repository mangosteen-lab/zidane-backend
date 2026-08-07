# Zidane — HTTP API Surface

Base: `/api/v1`. JSON in/out. Auth via `Authorization: Bearer <jwt>` (web) or
`X-Zidane-Token: <user token>` (automation). Every mutating endpoint writes to `audit_log`.

Conventions:

- List endpoints paginate: `?limit=50&cursor=<opaque>`, returning `{items, next_cursor}`.
- Errors: `{"error": {"code": "workflow.invalid", "message": "...", "details": {...}}}` with
  the appropriate 4xx/5xx.
- Role requirements per route follow the matrix in [01-data-model](01-data-model.md) §1.

---

## 1. Auth & users

| Method | Path | Notes |
|---|---|---|
| `POST` | `/auth/signup` | Public. `{email, password, display_name?}` → a new org + its owner, signed in. 409 on a duplicate email, 403 when `ZIDANE_ALLOW_SIGNUP=0` |
| `GET` | `/auth/signup-available` | Public. `{enabled}` — the login page hides its link when off |
| `POST` | `/auth/login` | `{email, password}` → `{access_token, refresh_token, user}` |
| `POST` | `/auth/refresh` | Rotating refresh tokens |
| `POST` | `/auth/logout` | Revokes the refresh token |
| `GET` | `/users/me` | Current user + role + org |
| `GET`/`POST` | `/users` | List / invite (owner) |
| `PATCH`/`DELETE` | `/users/{user_id}` | Change role, disable, remove (owner) |
| `GET`/`POST` | `/user-tokens` | List / create. **Plaintext returned once, at creation** |
| `DELETE` | `/user-tokens/{token_id}` | Revoke |
| `GET`/`PUT` | `/llm-config` | Per-user LLM configuration. `api_key` is write-only |
| `POST` | `/llm-config/test` | Validates the key with a 1-token call |

---

## 2. Agents

| Method | Path | Notes |
|---|---|---|
| `GET` | `/agents` | `?status=&label=os%3Dlinux&q=`. Merges the Mongo record with live Redis state |
| `GET` | `/agents/{id}` | Includes `in_flight`, current tasks, resource percentages |
| `PATCH` | `/agents/{id}` | `{name, capacity, labels, disabled}` → pushes `SET_*` over WS |
| `DELETE` | `/agents/{id}` | Deregister; refuses while tasks are in flight unless `?force=true` |
| `POST` | `/agents/{id}/drain` | `{drain: bool}` — finish current work, accept none |
| `POST` | `/agents/{id}/upgrade` | Forced `UPGRADE_AVAILABLE` push |
| `POST` | `/agents/{id}/machine-version` | `{machine_version}` — agent owns the value, replies with an ack |
| `POST` | `/agents/{id}/exec` | Ad-hoc command (operator+). Creates a real task so it is logged and auditable |
| `GET` | `/agents/{id}/logs?name=agent\|upgrade` | Pulls the agent's own log over WS |
| `GET` | `/agents/labels` | Distinct label keys/values in the fleet — used by the UI and the LLM |
| `GET` | `/agents/install` | Returns the one-liner install commands with a chosen token pre-filled |

`WS /ws/agent` — the agent protocol ([02-agent-protocol](02-agent-protocol.md)).

---

## 3. Hub resources

Uniform CRUD under `/hubs/{hub_id}/…`, plus flattened cross-hub reads under `/{kind}` for
browse-and-search.

| Method | Path | Notes |
|---|---|---|
| `GET`/`POST` | `/hubs` | List / attach a hub `{name, repo, branch, auth, priority}` |
| `PATCH`/`DELETE` | `/hubs/{id}` | Reconfigure / detach |
| `POST` | `/hubs/{id}/import` | Pull from git. `?dry_run=true` returns the diff without applying |
| `POST` | `/hubs/{id}/export` | Push dirty records. `{message, resource_ids?}` |
| `GET` | `/hubs/{id}/status` | Ahead/behind, dirty records, conflicts, last sync |
| `POST` | `/hubs/webhook/{id}` | GitHub push webhook (HMAC-verified) → triggers import |

| Method | Path |
|---|---|
| `GET` | `/scripts`, `/skills`, `/workflows`, `/config-maps`, `/schedules` (cross-hub, `?hub_id=` to filter) |
| `GET`/`POST` | `/hubs/{hub_id}/scripts` … and the same for the other four kinds |
| `GET`/`PUT`/`DELETE` | `/hubs/{hub_id}/scripts/{id}` … |
| `POST` | `/scripts/{id}/copy` | `{target_hub_id}` — the "fork from the official hub" action |
| `POST` | `/scripts/check` | Syntax check `{script_type, content}` without saving |
| `POST` | `/workflows/validate` | Full graph + binding + selector validation on a posted body |
| `POST` | `/workflows/{id}/run` | `{inputs}` → `{execution_id}` |
| `POST` | `/skills/{id}/compile` | Force a compile; `?force=true` bypasses the cache |
| `GET` | `/skills/{id}/plan` | Current compiled plan + status |
| `POST` | `/skills/{id}/plan/approve` | `{plan_id, approve: bool}` |

**Config-map value rules.** `GET` returns `{key, sensitive, has_value, value}` where `value`
is `""` for every sensitive entry, for every role. `PUT` accepting a blank value for an
existing sensitive key **preserves** the stored value — that is what lets the UI round-trip a
form without wiping secrets.

---

## 4. Executions

| Method | Path | Notes |
|---|---|---|
| `GET` | `/executions` | `?status=&workflow_id=&since=&limit=` |
| `GET` | `/executions/{id}` | Execution + all tasks + state + reservations |
| `POST` | `/executions/{id}/cancel` | `KILL`s in-flight tasks |
| `POST` | `/executions/{id}/retry` | Resumes from the first non-terminal step |
| `GET` | `/executions/{id}/graph` | Nodes + edges + per-node status, for the live canvas |
| `GET` | `/executions/{id}/events` | **SSE** — status transitions, state updates, progress |
| `GET` | `/tasks/{id}` | One task incl. `rendered` (env **keys** only) |
| `GET` | `/tasks/{id}/log` | `?offset=&limit=&tail=` — ranged read from the log store |
| `GET` | `/tasks/{id}/log/stream` | **SSE** live tail (served from the Redis Stream) |
| `GET` | `/tasks/{id}/log/search` | `?pattern=&context=3` — server-side grep, the triage path |
| `GET` | `/tasks/{id}/log/download` | Full log as a file |
| `GET` | `/tasks/{id}/artifacts` | Files registered via `@zidane:artifact` |

SSE is used rather than WebSocket for browser-facing streams: one-directional, survives
proxies, reconnects natively with `Last-Event-ID`. Both `/events` and `/log/stream` honour
`Last-Event-ID` so a reconnect resumes without a gap.

---

## 5. Schedules

| Method | Path | Notes |
|---|---|---|
| `GET`/`POST` | `/schedules` | |
| `PATCH`/`DELETE` | `/schedules/{id}` | |
| `POST` | `/schedules/{id}/trigger` | Fire now, out of band |
| `POST` | `/schedules/{id}/enable` | `{enabled: bool}` |
| `GET` | `/schedules/{id}/preview` | Next 10 fire times in the schedule's timezone |

---

## 6. Chat

| Method | Path | Notes |
|---|---|---|
| `GET`/`POST` | `/chats` | List / create `{title?, context?}` |
| `GET`/`DELETE` | `/chats/{id}` | |
| `POST` | `/chats/{id}/messages` | `{text}` → **SSE** stream of `assistant` / `tool_use` / `tool_result` / `approval_required` / `done` events |
| `POST` | `/chats/{id}/approve` | `{tool_call_id, approve: bool}` → resumes the same SSE stream |

Event payloads match modric's chat agent exactly, so the web client ports over.

---

## 7. Operational

| Method | Path | Notes |
|---|---|---|
| `GET` | `/healthz` | Liveness — no dependency checks |
| `GET` | `/readyz` | Mongo + Redis reachability; used by the load balancer |
| `GET` | `/metrics` | Prometheus, **authenticated and scoped to the caller's org** — the agent series carry machine names. Process gauges (up, uptime, services) are deployment-wide. Scrape with `X-Zidane-Token` |
| `GET` | `/version` | Backend version, commit, protocol version |
| `GET` | `/agent-releases/latest?channel=stable` | Self-upgrade manifest `{version, url, sha256}` |

---

## 8. Validation error shape

`POST /workflows/validate` is the contract the UI, the CLI and the LLM all share, so its
errors are structured rather than prose:

```jsonc
{
  "valid": false,
  "errors": [
    {"code": "binding.missing_dependency",
     "step": "unit-tests", "key": "ARTIFACT_URL", "produced_by": "build",
     "message": "step 'unit-tests' uses {{ARTIFACT_URL}} produced by 'build' but does not depend on it",
     "fix": {"op": "add_depends_on", "step": "unit-tests", "value": "build"}},
    {"code": "selector.conflict",
     "step": "smoke", "key": "os", "values": ["linux", "windows"],
     "message": "target 'builder' requires os=linux; script requires os=windows"}
  ],
  "warnings": [
    {"code": "ref.ambiguous", "ref": "build_server.py", "hubs": ["mstr", "official"],
     "message": "resolves in 2 hubs; qualify it as mstr/scripts/build_server.py"},
    {"code": "selector.no_match", "target": "builder", "selector": {"gpu": "a100"},
     "message": "no online agent matches; this workflow cannot currently be scheduled"}
  ]
}
```

The machine-readable `fix` object lets the UI offer a one-click repair and lets the chat agent
self-correct without another model round-trip.
