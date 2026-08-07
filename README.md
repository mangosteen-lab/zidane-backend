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
make run             # dev server on :17001, persisting to Mongo
make run-ephemeral   # dev server on :17001, in-memory (nothing survives a restart)
```

Redis stays optional: without `ZIDANE_REDIS_URL` the process runs single-replica. Mongo is
optional in the code too — that in-memory fallback is what lets the whole suite run with
zero infrastructure, and it is a first-class code path, not a test double — but `make run`
now opts into Mongo, because accounts that vanish on restart are nobody's idea of a dev
loop. See below.

## Configuration and `.env`

Settings come from the environment, and `.env` (git-ignored) sits in front of it. Copy
`.env.example` — or just run `make run`, which creates `.env` from it on first use.

**Precedence: the shell beats `.env`.** A one-off `ZIDANE_SKILL_POLICY=strict make run`
works without editing anything. `ZIDANE_ENV_FILE` points at a different file, and
`ZIDANE_ENV_FILE=` (empty) ignores dotenv entirely — which is what `make test` and the E2E
harness do, so what you put in `.env` can never change what they assert.

## Storage: `make run` persists

`make run` now starts against MongoDB (`mongodb://127.0.0.1:17017` out of `.env.example`),
because with no `ZIDANE_MONGO_URI` every repository keeps state in a dict and **a sign-up
does not survive a restart**.

```bash
make infra-up      # mongo + redis on 17017 / 17079
make run           # creates .env on first use, then persists to Mongo
make run-ephemeral # the old behaviour: in-memory, no Mongo needed
```

`.env.example` also sets `ZIDANE_REQUIRE_MONGO=1`, which makes an unreachable Mongo fatal
instead of a silent fall back to memory. The fallback is deliberate for tests and demos,
but on a server someone is about to create accounts in, it means losing them at the next
restart with only a log line to explain why. Unset it for the degraded-but-running
behaviour; `GET /healthz` always reports what actually connected.

The in-memory path remains a first-class code path: `make test` runs the whole unit suite
with zero infrastructure.

## Accounts and tenancy

`POST /api/v1/auth/signup` is public and creates **an org plus its owner**, then signs the
new account in. One account = one org = one tenant: `org_id` is on every record, every list
query filters on it, and every fetch-by-id compares it, so an account never sees another's
agents, workflows, executions, scripts, hubs or logs. `tests/test_tenancy.py` drives two
real accounts through the app and asserts that, by listing *and* by guessing ids.

An owner can invite others into their org with `POST /users`; those users share everything
in it. That is the multi-seat case, not the default.

Two consequences worth knowing:

- **Email is unique globally, not per org.** Sign-in takes an address and no org, so a
  duplicate would be an account nobody could reach. Both sign-up and `POST /users` return
  409 rather than create one.
- **`/metrics` is authenticated and org-scoped.** `zidane_agent_slots` is labelled with
  agent names, so an open endpoint would list every account's machines. Process-level
  gauges stay deployment-wide. Scrape with a user token in `X-Zidane-Token`.

Set `ZIDANE_ALLOW_SIGNUP=0` to close public sign-up; the web login page then hides its
link, and the endpoint returns 403. `ZIDANE_BOOTSTRAP_EMAIL`/`_PASSWORD` still seed a
first owner on an empty install, which is the way in when sign-up is off.

## Service log

The process always logs to stdout, and by default also to a rotating file:

| Variable | Default | |
| --- | --- | --- |
| `ZIDANE_LOG_FILE` | `logs/backend.log` | empty disables the file; stdout stays |
| `ZIDANE_LOG_LEVEL` | `INFO` | `DEBUG` when `ZIDANE_DEBUG=1` and this is unset |
| `ZIDANE_LOG_MAX_MB` | `50` | rotate past this size |
| `ZIDANE_LOG_FILE_COUNT` | `5` | files kept, live one included → 250MB ceiling |

Records are JSON (plain text under `ZIDANE_DEBUG`), and uvicorn's own loggers are folded
into the same file so startup and error lines are not split across two places. Don't
confuse these with `ZIDANE_LOG_DIR` and friends, which govern *task* logs — the output of
scripts the agents run.

Two caveats. `RotatingFileHandler` is not multi-process safe: under `make run` (uvicorn
`--reload`) or several replicas on one host, give each process its own `ZIDANE_LOG_FILE`,
or rely on stdout. And in a container, prefer stdout with the docker log driver —
`docker-compose.yml` sets `max-size: 50m, max-file: 5` to match.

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
    hub_providers.py   Git URL, GitHub API, and local-folder transports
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
| Config-maps, agent-side redaction | working |
| Envelope encryption at rest | **LLM API keys only** — config-map secret values are stored in the clear; see Known limitations |
| Log stores: disk (tested), S3/GCS/Azure (implemented), SSE live tail, server-side grep | working |
| Hubs: git import/export, GitHub/GitLab URLs + folder providers, multi-hub resolution, webhook | working |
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
- **Config-map secret values are not encrypted at rest.** `Vault` is wired into LLM API
  keys only (`llm_config.upsert`); `ConfigMapRepository` stores `entry.value` as given, so
  a secret is plaintext in Mongo. Everything *around* it works as designed — the value is
  never returned by any read API (`has_value` only), git export writes a placeholder, and
  the agent redacts it from logs — so the exposure is limited to database access. D7 in
  `docs/design/00-overview.md` describes the intended behaviour; the write path has not
  been implemented.
- **KMS key wrapping** (`aws-kms`/`gcp-kms`/`vault`) is not implemented; envelope
  encryption of LLM keys uses `ZIDANE_MASTER_KEY`. Without that variable, they are stored
  as `v: 0` plaintext and every write logs a warning.
