# zidane-backend

Orchestration backend for Zidane: user and agent management, the `/ws/agent` gateway, the
execution engine, and log management.

Design spec: [`docs/design/`](docs/design/) — start with
[00-overview.md](docs/design/00-overview.md).

## Quick start

```bash
make install         # uv venv + deps
make test            # unit suite (no Mongo, no Redis required)
make infra-up        # mongo + redis via docker compose (host ports 17017 / 17079)
make integration     # the suite that needs them; skips itself if they are down
make e2e             # real backend + two real agents + a real workflow
make check-all       # lint + unit + integration + e2e
make run             # dev server on :17001
```

Every backing service is optional. With no `ZIDANE_MONGO_URI`, repositories keep state in
memory; with no `ZIDANE_REDIS_URL`, the process runs single-replica. That is what lets the
whole suite run with zero infrastructure — and it is a first-class code path, not a test
double, so the tests exercise the same logic the server does.

## Layout

```
app/
  main.py              FastAPI app, /ws/agent route, health endpoints
  settings.py          environment configuration
  dependencies.py      the process-wide component container
  core/
    infrastructure.py  Mongo/Redis with graceful degradation
    repository.py      base repo: Mongo path + in-memory fallback
    auth.py            argon2/pbkdf2 passwords, stdlib HS256 JWT
    accounts.py        orgs, users, agent-registration tokens
    agents.py          durable agent records, label matching
    registry.py        live sessions, slot-based capacity, placement
    scripts.py         script records
    skills.py          SKILL.md parsing + records
    hubs.py            hub records and the multi-hub reference resolver
    hub_providers.py   GitHub API and local-folder transports
    hub_sync.py        git import/export, merge and prune semantics
    schedules.py       cron/interval triggers and the tick loop
    workflows.py       workflow definitions
    config_maps.py     config-maps; secret values never leave the backend
    executions.py      execution + task records
    engine.py          the dependency-driven concurrent scheduler
    validation.py      workflow validation (incl. the depends_on binding check)
    substitution.py    {{...}} rendering, conditions, for_each
    markers.py         @zidane: marker parsing
    logstore.py        LogStore protocol, DiskLogStore, live broadcaster
  ws/agent_ws.py       the agent protocol, backend side
  api/                 REST + SSE
scripts/e2e_demo.py    the vertical-slice proof
```

## Three rules worth knowing before you edit

**1. `{{KEY}}` and `${KEY}` are different things.** `{{KEY}}` is resolved by the backend at
dispatch from execution state. `${KEY}` is left completely untouched and resolved by the
agent's shell from the process environment. Substituting `${...}` server-side would break
every ported script.

**2. A script's name *is* its filename.** Import derives the name from the basename, and
`normalize_script_name()` gives a UI-created script the extension its type implies. Break
that and the git round trip stops converging: the export writes `cleanup.sh`, the next
import reads it as a different script, and the original gets pruned.

**3. A step consuming another step's output must declare `depends_on`.** The engine runs
independent steps in parallel, so implicit topological ordering does not save you.
`validate_workflow()` traces every `{{KEY}}` to its producer and rejects the workflow if
that producer is not a transitive `depends_on` ancestor. This is deliberately a *compile
error*, not a runtime race.

## What is implemented

| Area | State |
|---|---|
| Auth: login, rotating refresh tokens, RBAC roles, agent tokens | working |
| `/ws/agent` protocol v1: RESUME replay, ACK, drain, config push, upgrade | working |
| Slot-based capacity, label matching, placement ranking | working |
| Execution engine: parallel steps, lazy `for_each`, conditions, step + execution retry | working |
| Notifications: script, email and webhook channels | working |
| Config-maps, envelope encryption at rest, agent-side redaction | working |
| Log stores: disk (tested), S3/GCS/Azure (implemented), SSE live tail, server-side grep | working |
| Hubs: git import/export, GitHub + folder providers, multi-hub resolution, webhook | working |
| Skills: SKILL.md parsing, LLM compiler with plan cache, validation gauntlet, approval gate | working |
| Chat assistant: resumable tool loop, approval gate with diffs, compaction | working |
| Schedulers: cron/interval, misfire policy, preview | working |
| Redis cluster registry (Lua slot claim) + cross-replica dispatch | working |
| Task leases, leader election, reconciler with re-adopt | working |
| Metrics, agent release manifest, ad-hoc agent exec | working |
| Audit log: middleware coverage, redaction, LLM attribution, read API | working |
| Retention: per-org log + audit ageing in the leader-elected pass | working |

## Known limitations

- **The scale numbers in `docs/design/07-scaling-ops.md` §2 are design targets, not
  measurements.** Correctness now runs against real Mongo and Redis (`make check-all`);
  throughput has not been load-tested.
- **Only a single-node Redis is exercised.** Sentinel/Cluster topologies, failover and
  network partitions are unexercised.
- **Object log stores need their vendor SDK installed** (`boto3`, `google-cloud-storage`,
  `azure-storage-blob`) and have no integration test; disk is the tested path.
- **Dynamic skills** (`mode: dynamic`) parse and store but do not dispatch — only
  `mode: compiled` runs.
- **KMS key wrapping** (`aws-kms`/`gcp-kms`/`vault`) is not implemented; envelope
  encryption uses `ZIDANE_MASTER_KEY`. Without that variable, secrets are stored as
  `v: 0` plaintext and every write logs a warning.
