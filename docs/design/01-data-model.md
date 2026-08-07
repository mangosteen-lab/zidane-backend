# Zidane — Data Model (MongoDB)

Conventions:

- Every collection has a UUIDv4 string primary key named `<entity>_id`, **not** `_id`.
  (`_id` stays Mongo's own; this keeps records JSON-serializable and stable across export.)
- Timestamps are epoch seconds (`float`), named `created_at` / `updated_at`.
- Hub-managed records carry `hub_id` + `source_filename` + `content_sha`.
- User-managed records carry `org_id` and, where personal, `owner` (the user id).
- Repositories follow modric's pattern: a `mongo_db is None` path falls back to an in-memory
  dict so unit tests run without infrastructure.

---

## 1. Identity & tenancy

**One account, one org.** Public sign-up (`POST /auth/signup`) creates an org *and* its
owner in one step, so by default an org holds exactly one user. `org_id` is therefore the
per-user isolation boundary: every collection below carries it, every list query filters
on it, and every fetch-by-id compares it before returning. An account starts empty and
cannot see another account's agents, workflows, executions, scripts, hubs or logs — the
same guarantee modric gets from its `owner` field, expressed through the org that D9
already introduced for RBAC.

An org can still hold several users: its owner may invite them with `POST /users`, and
they share everything in it. That is the multi-seat case, not the default.

Because sign-in resolves an address with no org in hand, **email is unique globally**, not
per org — a duplicate would produce an account nobody could sign into, so both sign-up and
`POST /users` refuse one with 409.

### `orgs`
```jsonc
{
  "org_id": "uuid",
  "name": "MicroStrategy",
  "settings": {
    "log_retention_days": 30,
    "default_task_timeout": 3600,
    "max_concurrent_executions": 200
  },
  "created_at": 0.0
}
```

### `users`
```jsonc
{
  "user_id": "uuid",
  "org_id": "uuid",
  "email": "sean@example.com",          // unique GLOBALLY (sign-in takes no org)
  "password_hash": "$argon2id$...",
  "display_name": "Sean",
  "role": "owner|admin|operator|viewer",
  "disabled": false,
  "last_login_at": 0.0,
  "created_at": 0.0, "updated_at": 0.0
}
```

**Roles** (checked by a single `require_role()` dependency):

| Capability | viewer | operator | admin | owner |
|---|:--:|:--:|:--:|:--:|
| Read workflows/executions/logs | ✓ | ✓ | ✓ | ✓ |
| Trigger an execution, cancel/retry | | ✓ | ✓ | ✓ |
| Create/edit scripts, skills, workflows | | ✓ | ✓ | ✓ |
| Read secret config-map **keys** | | ✓ | ✓ | ✓ |
| Write secret config-map **values** | | | ✓ | ✓ |
| Manage agents (capacity, labels, remove) | | | ✓ | ✓ |
| Manage hubs, users, LLM config, billing | | | | ✓ |

Secret **values** are never readable through the API by anyone — writes only.

### `user_tokens`
Agent registration credentials. The plaintext is shown once at creation.
```jsonc
{
  "token_id": "uuid",
  "org_id": "uuid", "owner": "user_id",
  "name": "linux-fleet",
  "token_hash": "sha256:...",           // lookup by hash; plaintext never stored
  "prefix": "zdn_a1b2",                 // shown in UI for identification
  "scopes": ["agent:register"],
  "label_constraints": {"env": "prod"},  // optional: agents using this token may only claim these labels
  "expires_at": 0.0,
  "last_used_at": 0.0,
  "revoked": false,
  "created_at": 0.0
}
```

`label_constraints` is a hardening step modric lacks: a compromised token cannot register an
agent that impersonates a `gpu=a100` box to steal that work.

### `llm_configs`
One per user (or org default when `owner` is null).
```jsonc
{
  "llm_config_id": "uuid",
  "org_id": "uuid", "owner": "user_id|null",
  "provider": "anthropic|openai|azure-openai|bedrock",
  "model": "claude-opus-5",
  "api_key_enc": {"v": 1, "dek_id": "uuid", "ct": "base64", "nonce": "base64"},
  "base_url": "",
  "max_tokens": 8192, "temperature": 0.0,
  "created_at": 0.0, "updated_at": 0.0
}
```

---

## 2. Fleet

### `agents`
The **durable** record. Live connection state lives in Redis (see
[07-scaling-ops](07-scaling-ops.md)); this collection survives disconnects so an agent keeps
its id, labels and history across restarts.

```jsonc
{
  "agent_id": "uuid",
  "org_id": "uuid", "owner": "user_id",
  "name": "build-linux-01",
  "hostname": "ip-10-0-1-7", "ip": "10.0.1.7",
  "os": "linux", "arch": "x86_64", "container": false,

  "labels": {"os": "linux", "template": "LINUX_ABA", "env": "prod"},
  "capacity": 4,                        // max concurrent tasks
  "disabled": false,                    // operator drain toggle: finishes current work, takes no new

  "agent_version": "1.4.2",             // agent software
  "version_code": 10402,
  "machine_version": 2026080601,        // user-defined YYYYMMDDXX, 0 = unset
  "auto_upgrade": true, "upgrade_channel": "stable",
  "commit": "abc1234",

  "status": "ONLINE|OFFLINE|DRAINING",  // last known; authoritative copy is Redis
  "last_seen_at": 0.0,
  "first_registered_at": 0.0,
  "last_upgrade_status": "", "last_upgrade_message": "",
  "created_at": 0.0, "updated_at": 0.0
}
```

Indexes: `{org_id: 1, status: 1}`, `{agent_id: 1}` unique, `{org_id: 1, "labels.$**": 1}`
(wildcard, for selector queries).

> **Labels vs. capacity.** Labels answer *can* this agent run the step; capacity answers
> *may* it right now. Both are enforced at dispatch — see [03-scheduling](03-scheduling.md).

---

## 3. Hubs

### `hubs`
```jsonc
{
  "hub_id": "uuid",
  "org_id": "uuid", "owner": "user_id|null",   // null = org-wide
  "name": "mstr",                              // used to qualify refs: "mstr/scripts/build.py"
  "kind": "official|private",
  "repo": "mangosteen-lab/zidane-hubs",
  "branch": "main",
  "root_path": "",                             // subdirectory, if the hub is not at repo root
  "auth": {"mode": "token|app|public",
           "token_enc": {"v":1,"dek_id":"uuid","ct":"...","nonce":"..."}},
  "priority": 100,                             // lower wins on bare-name resolution
  "read_only": false,                          // official hub is read-only for normal users
  "sync": {
    "last_import_at": 0.0, "last_export_at": 0.0,
    "last_commit_sha": "", "auto_import": true, "webhook_secret_enc": {}
  },
  "created_at": 0.0, "updated_at": 0.0
}
```

The official hub is seeded with `priority: 1000` and `read_only: true`, so a user hub always
shadows it on a bare-name collision. See [04-hub-sync](04-hub-sync.md).

---

## 4. Hub-managed resources

All four share a common envelope:

```jsonc
{
  "<x>_id": "uuid", "org_id": "uuid", "hub_id": "uuid",
  "name": "build-server",                // unique per (hub_id, kind)
  "description": "",
  "source_filename": "scripts/py/build_server.py",  // exact round-trip path
  "content_sha": "sha1:...",             // git blob sha of last import/export
  "dirty": false,                        // edited in UI since last export
  "created_at": 0.0, "updated_at": 0.0
}
```

### `scripts`
```jsonc
{
  "script_id": "uuid", "org_id": "uuid", "hub_id": "uuid",
  "name": "build-server",
  "path": "scripts/py/build_server.py",
  "script_type": 2,                      // 1=bat 2=python 3=shell 4=powershell 5=ruby 6=perl
  "content": "#!/usr/bin/env python3\n...",
  "inputs":  [{"key": "BRANCH", "label": "Branch", "default": "main", "required": true}],
  "outputs": [{"key": "ARTIFACT_URL", "label": "Artifact"}],
  "required_labels": {"os": "linux"},    // declared prerequisites — see below
  "default_timeout": 1800,
  "source_filename": "scripts/py/build_server.py", "content_sha": "...", "dirty": false
}
```

`required_labels` is Zidane-specific and **mandatory in spirit**: the spec says every
script/skill declares the labels it needs. A step may narrow but never contradict them —
the dispatcher merges `script.required_labels` with `step.selector` and rejects conflicts at
validation time, not at runtime.

Script `inputs`/`outputs` are declared in the hub manifest (`.zidane/manifest.json`) so a git
round-trip does not lose them — the script file itself stays a plain executable.

### `skills`
```jsonc
{
  "skill_id": "uuid", "org_id": "uuid", "hub_id": "uuid",
  "name": "rotate-log-archives",
  "path": "skills/rotate-log-archives/SKILL.md",
  "frontmatter": {
    "name": "rotate-log-archives",
    "description": "Compress and ship logs older than N days to S3",
    "required_labels": {"os": "linux"},
    "inputs":  [{"key": "DAYS", "default": "7"}],
    "outputs": [{"key": "ARCHIVED_COUNT"}],
    "allowed_scripts": ["mstr/scripts/s3_put.py"],   // whitelist the compiler may reference
    "mode": "compiled|dynamic",                       // default compiled
    "timeout": 900
  },
  "body_md": "## Goal\n...",
  "content_sha": "...", "source_filename": "skills/rotate-log-archives/SKILL.md"
}
```

### `compiled_plans`
The skill→scripts cache. **This collection is why skills are affordable.**
```jsonc
{
  "plan_id": "uuid", "org_id": "uuid", "skill_id": "uuid",
  "cache_key": "sha256(skill_content_sha | input_schema_sha | provider | model | compiler_version)",
  "steps": [
    {"name": "find-old-logs", "kind": "inline",
     "script_type": 3, "script_content": "find ${LOG_DIR} -mtime +${DAYS} ...",
     "input_mapping": {"DAYS": "{{DAYS}}"}, "output_mapping": {"FILES": "FILES"}},
    {"name": "ship", "kind": "ref", "script_ref": "mstr/scripts/s3_put.py",
     "input_mapping": {"PATHS": "{{FILES}}"}, "depends_on": ["find-old-logs"]}
  ],
  "model": "claude-opus-5",
  "compiler_version": 3,
  "status": "DRAFT|APPROVED|REJECTED",
  "approved_by": "user_id", "approved_at": 0.0,
  "usage": {"input_tokens": 0, "output_tokens": 0},
  "created_at": 0.0
}
```

Unique index on `{org_id: 1, cache_key: 1}`. See [05-skills-llm](05-skills-llm.md) for the
approval gate — an unapproved plan never dispatches in `strict` mode.

### `workflows`
```jsonc
{
  "workflow_id": "uuid", "org_id": "uuid", "hub_id": "uuid",
  "name": "nightly-aba-validation",
  "inputs": [{"key": "BRANCH", "label": "Branch", "default": "main", "required": true}],
  "state":  [{"key": "ARTIFACT_URL", "value": ""}],     // seeded execution state
  "targets": [                                          // named agent pools
    {"name": "builder", "selector": {"os": "linux", "template": "LINUX_ABA"},
     "sticky": true,  "count": 1},
    {"name": "testers", "selector": {"os": "linux"},
     "sticky": false, "count": 4}
  ],
  "steps": [
    {
      "name": "build",
      "uses": "script:mstr/scripts/build_server.py",   // or "skill:rotate-log-archives" or "inline"
      "target": "builder",
      "script_type": 2, "script_content": "",          // only for uses:"inline"
      "args": [],
      "timeout": 1800,
      "input_mapping":  {"BRANCH": "{{BRANCH}}"},
      "output_mapping": {"ARTIFACT_URL": "ARTIFACT_URL"},
      "config_maps": [{"name": "mstr-dev", "keys": {"S3_TOKEN": "S3_TOKEN"}}],
      "depends_on": [],
      "when": "",                                       // falsy -> SKIPPED
      "for_each": "",                                   // list input -> ${ITEM} per copy
      "retry": {"max_attempts": 2, "backoff_seconds": 30, "on": ["FAILED", "LOST"]},
      "continue_on_error": false,
      "position": {"x": 0, "y": 0}                      // canvas layout
    }
  ],
  "notification": {
    "enabled": true, "on_events": ["COMPLETED", "FAILED", "TERMINATED"],
    "email_enabled": true,
    "webhook_url": "", "github_pr_enabled": false, "github_pr_url": "",
    "script_ref": "", "config_maps": []
  },
  "concurrency": {"group": "nightly-aba", "policy": "queue|skip|cancel_previous"},
  "source_filename": "workflows/nightly-aba-validation.yaml", "content_sha": "...", "dirty": false
}
```

New vs. modric: per-step `retry` and `continue_on_error`, and a workflow-level `concurrency`
group so a cron that fires while the previous run is still going has a defined behaviour
instead of piling up.

### `config_maps`
```jsonc
{
  "config_map_id": "uuid", "org_id": "uuid", "hub_id": "uuid",
  "name": "mstr-dev",
  "entries": [
    {"key": "REGISTRY_URL", "value": "registry.example.com", "sensitive": false},
    {"key": "S3_TOKEN", "value": "", "sensitive": true,
     "value_enc": {"v": 1, "dek_id": "uuid", "ct": "base64", "nonce": "base64"}}
  ],
  "source_filename": "configmaps/mstr-dev.yaml", "content_sha": "...", "dirty": false
}
```

Rules (inherited from modric, tightened):

- **Git owns the key set.** Import makes the stored keys match the file: keys absent from the
  file are dropped, new keys added, surviving keys **keep their stored values**.
  To remove a key permanently, delete it from YAML and re-import — deleting only in the UI
  is undone on the next import.
- **Backend owns secret values.** Export writes `xxx` for `sensitive: true`. Import never
  overwrites a stored secret value.
- Secret plaintext is never returned by any read API — only `has_value: true|false`.

### `schedules`
```jsonc
{
  "schedule_id": "uuid", "org_id": "uuid", "hub_id": "uuid", "owner": "user_id",
  "name": "nightly-aba",
  "workflow_ref": "mstr/workflows/nightly-aba-validation",
  "enabled": true,
  "trigger": {"kind": "cron", "expr": "0 2 * * *", "timezone": "America/New_York"},
  // or {"kind": "interval", "seconds": 900}
  // or {"kind": "event", "event": "hub.updated", "filter": {...}}
  "inputs": {"BRANCH": "main"},
  "misfire_policy": "fire_once|skip",     // behaviour after backend downtime
  "next_fire_at": 0.0, "last_fire_at": 0.0, "last_execution_id": "",
  "source_filename": "schedulers/nightly-aba.yaml", "content_sha": "...", "dirty": false
}
```

---

## 5. Execution state

### `executions`
One document per run. Kept small — logs live elsewhere, Mongo's 16 MB cap is real.
```jsonc
{
  "execution_id": "uuid", "org_id": "uuid", "owner": "user_id",
  "workflow_id": "uuid", "workflow_name": "nightly-aba-validation",
  "workflow_snapshot_sha": "sha256:...",   // the exact definition that ran
  "resolved_refs": {"script:build_server.py": "script_id:uuid@hub_id:uuid"},  // frozen at launch
  "trigger": {"kind": "manual|schedule|event|api|chat", "by": "user_id", "schedule_id": ""},
  "inputs": {"BRANCH": "main"},
  "state":  {"ARTIFACT_URL": "https://..."},   // mutated by @zidane:set
  "execute_status": "", "notify_message": "",  // dedicated fields, not user state
  "status": "QUEUED|SCHEDULED|RUNNING|COMPLETED|FAILED|TERMINATED",
  "reservations": [{"target": "builder", "agent_ids": ["uuid"]}],   // sticky targets only
  "concurrency_group": "nightly-aba",
  "attempt": 1,                                 // whole-execution retry counter
  "queued_at": 0.0, "started_at": 0.0, "finished_at": 0.0,
  "created_at": 0.0, "updated_at": 0.0
}
```

Indexes: `{org_id: 1, status: 1, created_at: -1}`, `{workflow_id: 1, created_at: -1}`,
`{concurrency_group: 1, status: 1}`.

### `tasks`
One per step attempt-group. This is the scheduling unit.
```jsonc
{
  "task_id": "uuid", "org_id": "uuid",
  "execution_id": "uuid",
  "step_name": "build",
  "task_index": 0,                       // stable ordinal; log path key
  "for_each_item": null,                 // the ${ITEM} value, when fanned out
  "status": "QUEUED|SCHEDULED|RUNNING|COMPLETED|FAILED|TERMINATED|SKIPPED|LOST",
  "selector": {"os": "linux"},           // merged script.required_labels + target.selector
  "agent_id": "uuid|null",
  "attempts": [
    {"attempt": 1, "command_id": "uuid", "agent_id": "uuid",
     "started_at": 0.0, "finished_at": 0.0,
     "exit_code": 1, "status": "FAILED", "error": "timeout after 1800s"}
  ],
  "rendered": {                          // what actually ran, post-substitution (secrets masked)
    "script_type": 2, "content_sha": "sha256:...", "args": [],
    "env_keys": ["BRANCH", "S3_TOKEN"]   // keys only — never values
  },
  "outputs": {"ARTIFACT_URL": "https://..."},
  "log_ref": {"store": "disk", "key": "exec/<execution_id>/0.log", "bytes": 40213},
  "queued_at": 0.0, "started_at": 0.0, "finished_at": 0.0
}
```

`rendered` (with `env_keys`, never `env_values`) is what powers the chat agent's
`get_rendered_step` troubleshooting tool without ever leaking a secret.

Indexes: `{execution_id: 1, task_index: 1}` unique, `{org_id: 1, status: 1}`,
`{agent_id: 1, status: 1}`.

### `chats`
```jsonc
{
  "chat_id": "uuid", "org_id": "uuid", "owner": "user_id",
  "title": "Why did nightly-aba fail?",
  "context": {"execution_id": "uuid"},
  "messages": [ /* canonical role/content/tool_calls records */ ],
  "pending_approval": {"tool_call_id": "", "name": "", "input": {}, "summary": "", "diff": ""},
  "created_at": 0.0, "updated_at": 0.0
}
```

### `audit_log`
Append-only. Every state-changing API call and every LLM-initiated action.
```jsonc
{
  "audit_id": "uuid", "org_id": "uuid", "actor": "user_id|agent_id|system|llm",
  "action": "workflow.update", "target": "workflow_id:uuid",
  "before_sha": "", "after_sha": "",
  "source_ip": "", "at": 0.0
}
```
TTL index on `at` per org retention.

---

## 6. Index summary

```js
db.users.createIndex({email: 1}, {unique: true})   // global: sign-in takes no org
db.user_tokens.createIndex({token_hash: 1}, {unique: true})
db.agents.createIndex({agent_id: 1}, {unique: true})
db.agents.createIndex({org_id: 1, status: 1})
db.agents.createIndex({org_id: 1, "labels.$**": 1})
db.scripts.createIndex({hub_id: 1, name: 1}, {unique: true})
db.skills.createIndex({hub_id: 1, name: 1}, {unique: true})
db.workflows.createIndex({hub_id: 1, name: 1}, {unique: true})
db.config_maps.createIndex({hub_id: 1, name: 1}, {unique: true})
db.schedules.createIndex({org_id: 1, enabled: 1, next_fire_at: 1})
db.compiled_plans.createIndex({org_id: 1, cache_key: 1}, {unique: true})
db.executions.createIndex({org_id: 1, status: 1, created_at: -1})
db.executions.createIndex({concurrency_group: 1, status: 1})
db.tasks.createIndex({execution_id: 1, task_index: 1}, {unique: true})
db.tasks.createIndex({agent_id: 1, status: 1})
db.audit_log.createIndex({at: 1}, {expireAfterSeconds: 7776000})
```
