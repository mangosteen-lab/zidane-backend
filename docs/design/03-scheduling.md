# Zidane — Scheduling, Matching & Execution

The core loop: a workflow becomes an **execution**; its steps become **tasks**; each task is
matched to an **agent** by labels, admitted by **capacity**, dispatched as a **command**, and
its result folds back into execution **state**.

---

## 1. Label matching

A step's effective selector is the merge of three sources, most specific last:

```
effective_selector = target.selector  ⊎  resource.required_labels  ⊎  step.selector_override
```

`⊎` is a **conflict-detecting** merge: if two sources give different values for the same key,
this is a **validation error**, not a silent override. It is caught by `validate_workflow()`
at save time and again before launch — never at dispatch, where it would strand a running
execution.

Matching itself is modric's rule, kept: every `key=value` in the selector must be present in
the agent's labels, compared case-insensitively on both key and value. An empty selector
matches every agent.

```python
def matches(agent_labels: dict[str, str], selector: dict[str, str]) -> bool:
    lowered = {k.lower(): str(v).lower() for k, v in agent_labels.items()}
    return all(lowered.get(k.lower()) == str(v).lower() for k, v in selector.items())
```

**Why required_labels on the resource matters.** The spec mandates that scripts and skills
declare the labels they need. That declaration is what makes a hub shareable: a workflow
author pulling `mstr/scripts/build_server.py` into a step does not need to know it only runs
on `os=linux` — the constraint travels with the script and is enforced automatically.

### Planned extension (v2, not in scope now)

Selector values will accept `in [a, b]`, `!=`, and `exists`. The schema is designed so a
string value stays valid and richer forms are objects: `{"op": "in", "values": [...]}`.

---

## 2. Capacity: slot-based admission (D1)

Modric reserves a **whole machine** for the life of a job and runs one step at a time on it.
Zidane's spec defines capacity as *max concurrent tasks*, so Zidane reserves **slots**.

### Targets

A workflow declares named targets; every step names one:

```yaml
targets:
  - name: builder
    selector: {os: linux, template: LINUX_ABA}
    sticky: true          # one agent chosen at launch, held for the whole execution
    count: 1
  - name: testers
    selector: {os: linux}
    sticky: false         # each step picks any matching agent with a free slot
    count: 4              # max concurrent tasks this target may run
```

| | `sticky: true` | `sticky: false` |
|---|---|---|
| Agent chosen | once, at launch | per task |
| Slot held | for the whole execution | only while the task runs |
| Workdir | reused (`workdir_mode: sticky`) | ephemeral, deleted after |
| Use when | steps share filesystem state (build → package → test the same tree) | steps are independent (lint, unit tests, notifications) |
| `TARGET_<NAME>_IP` exposed | yes | no (undefined until the task is placed) |

Default is `sticky: false`. This is the efficiency win: a `capacity=10` machine can service
ten independent short steps concurrently instead of being monopolised.

Sticky reservation happens **before** the execution is marked RUNNING. If any sticky target
has no matching agent with a free slot, the execution stays `QUEUED` and is retried by the
admission loop — it never partially reserves and deadlocks holding slots.

### Slot accounting in Redis

Per agent: `HASH agent:{agent_id}` with fields `capacity`, `in_flight`, `replica`,
`labels_json`, `disabled`, `last_seen`.

Claiming a slot must be atomic across replicas, so it is a Lua script:

```lua
-- KEYS[1] = agent:{agent_id}   ARGV[1] = command_id   ARGV[2] = now
local h = redis.call('HMGET', KEYS[1], 'capacity', 'in_flight', 'disabled')
if not h[1] then return -1 end                       -- unknown/offline agent
if h[3] == '1' then return -2 end                    -- drained
local cap, inflight = tonumber(h[1]), tonumber(h[2] or '0')
if inflight >= cap then return -3 end                -- full
redis.call('HINCRBY', KEYS[1], 'in_flight', 1)
redis.call('SADD', KEYS[1] .. ':slots', ARGV[1])     -- which commands hold slots
return cap - inflight - 1                            -- remaining
```

Release is the mirror (`SREM` + `HINCRBY -1`, floored at 0) and runs on **any** terminal
outcome, including `COMMAND_REJECTED` and lease expiry. Slots are also released by the
reconciler, so a lost release never leaks capacity permanently.

---

## 3. Placement

Candidate set = online, not disabled, `matches(selector)`, `in_flight < capacity`.

Ranking, in order:

1. **Sticky affinity** — if the target is sticky and already reserved, that agent only.
2. **Most free slots** (`capacity - in_flight`), descending — spreads load.
3. **Lowest resource pressure** — `max(cpu_percent, memory_percent)` ascending, from the last
   heartbeat. Breaks ties toward the genuinely idle box, not just the numerically free one.
4. **Least-recently-dispatched** — a rotation guard so ties don't always land on the same agent.

Placement is optimistic: the winner is asked to claim a slot; on `-3` (full) or a
`COMMAND_REJECTED`, it is removed from the candidate set and the next is tried. After the set
is exhausted the task returns to `QUEUED` with a short backoff.

A task that stays `QUEUED` longer than `unschedulable_timeout` (default 30 min) fails with a
diagnosable message — *"no agent matches `{os: linux, gpu: a100}`; 12 agents online, 0 match
labels, 0 match with free capacity"*. Silent starvation is the worst failure mode in a
label-matched fleet, so this message is a product feature, not an afterthought.

---

## 4. Capacity drift reconciliation

Redis counters can drift (a replica dies between claim and dispatch). Every heartbeat carries
the agent's own `in_flight`, and the agent is authoritative:

```
on PONG:
    if pong.in_flight != redis.in_flight and pong.ts > last_claim_ts + grace(30s):
        redis.in_flight = pong.in_flight
        log.warning("capacity drift corrected", agent_id, was, now)
```

The `grace` window avoids correcting a claim that is legitimately in flight but not yet
running on the agent.

---

## 5. The execution engine

Ported from modric's `_execute_job`, generalised from machines to targets.

```
launch(workflow, inputs):
    1. resolve refs -> freeze resolved_refs, snapshot the definition (workflow_snapshot_sha)
    2. validate: DAG acyclic, selectors non-conflicting, every {{KEY}} has a producer or input
    3. apply concurrency policy for the group
    4. expand for_each -> concrete tasks; topo sort
    5. reserve sticky targets (all-or-nothing)
    6. status = RUNNING; enter the scheduler loop
```

### The scheduler loop

A step is **ready** once every `depends_on` is `COMPLETED` or `SKIPPED`. All ready tasks are
launched concurrently, bounded by:

- each target's `count`,
- each agent's capacity,
- the org's `max_concurrent_executions`.

On each task completion: apply `output_mapping` to state, re-evaluate `when` for newly ready
steps, launch the next wave.

**Ordering contract (carried over, and now load-bearing).** A step consuming another step's
output *must* declare `depends_on`. In modric's old sequential engine, topological order
accidentally guaranteed producers ran first, so a missing `depends_on` was invisible. With
real parallelism it is a race. Mitigation: `validate_workflow()` statically traces every
`{{KEY}}` in a step's `input_mapping` to its producing step and **errors** if that step is not
a transitive `depends_on` ancestor. This turns modric's documented footgun into a compile error.

### Failure handling

```
task fails
  ├─ attempts < step.retry.max_attempts and status in step.retry.on
  │     └─ re-queue after backoff_seconds (new command_id, same task_id)
  ├─ step.continue_on_error
  │     └─ mark FAILED, keep scheduling dependents (they see the step as satisfied)
  └─ otherwise
        └─ stop launching new tasks; let in-flight tasks drain; execution -> FAILED
```

Cancellation (`TERMINATED`) sends `KILL` to every in-flight command and stops the loop.

**Retry of an execution** resumes from the first non-terminal step, reusing completed steps'
outputs — modric's behaviour, and the reason `tasks` stores per-attempt records rather than
overwriting.

### Notification

On a terminal status in `notification.on_events`, the engine runs a synthetic final task with
`ExecuteStatus` and `NotifyMessage` in its env, plus any independently enabled channels
(email, webhook, GitHub PR comment). Channels are independent: email can fire with no script.

---

## 6. Concurrency groups

```yaml
concurrency: {group: "nightly-aba", policy: "queue"}
```

| policy | Behaviour when the group already has a RUNNING execution |
|---|---|
| `queue` (default) | New execution waits in `QUEUED` until the group frees |
| `skip` | New execution is dropped, recorded as `SKIPPED` with a reason |
| `cancel_previous` | Running execution is `TERMINATED`, new one proceeds |

Enforced by a Redis lock keyed on `concurrency:{org_id}:{group}` plus the
`{concurrency_group, status}` index for recovery. This closes modric's gap where a 2 a.m. cron
firing over a still-running 2 a.m. job silently doubled fleet load.

---

## 7. Schedulers

A single **leader** replica (Redis lock, 10 s TTL, renewed) runs the tick loop every 5 s:

```
for each enabled schedule where next_fire_at <= now:
    atomically CAS next_fire_at -> compute_next(trigger, now)   # claim the fire
    launch(workflow_ref, inputs, trigger={kind: schedule, schedule_id})
```

The CAS-before-launch ordering means a leader crash mid-launch produces at most one missed
run, never a duplicate.

**Misfire policy** — after backend downtime, a cron with many missed slots:

- `fire_once` (default): run once immediately, then resume the normal cadence.
- `skip`: do not run; jump to the next future slot.

Cron uses `croniter` with per-schedule IANA timezone, so DST transitions behave.

---

## 8. Substitution and state

Two distinct syntaxes, kept strictly separate:

| Syntax | Evaluated | By | Sees |
|---|---|---|---|
| `{{KEY}}` | at dispatch | backend | execution inputs + state + built-ins |
| `${KEY}` | at run time | agent/shell | the process environment |

`input_mapping` maps a script input name to a source: `'{{KEY}}'` reads from state,
`' literal'` (space-prefixed) is a literal. `output_mapping` routes harvested
`@zidane:set` outputs into state keys. `config_maps` bind config keys into the step env
**only** — possibly sensitive, so never written to state and never persisted.

Conditions (`when`) are truthy/falsy — empty, `0`, `false`, `no`, `off` are falsy — or a
`==`/`!=` comparison after substitution (`{{BuildIServer}} == yes`). Falsy → `SKIPPED`, and a
`SKIPPED` step satisfies its dependents.

`for_each` fans a step over a list-valued input, one task per item, `${ITEM}` and
`${ITEM_INDEX}` in env. The fanned tasks are independent and run concurrently subject to the
target's `count`.

---

## 9. Worked example

```yaml
name: nightly-aba-validation
inputs:
  - {key: BRANCH, default: main, required: true}
targets:
  - {name: builder, selector: {template: LINUX_ABA}, sticky: true,  count: 1}
  - {name: pool,    selector: {os: linux},           sticky: false, count: 4}
steps:
  - name: build
    uses: script:mstr/scripts/build_server.py     # required_labels: {os: linux}
    target: builder
    input_mapping:  {BRANCH: "{{BRANCH}}"}
    output_mapping: {ARTIFACT_URL: ARTIFACT_URL}
    config_maps: [{name: mstr-dev, keys: {S3_TOKEN: S3_TOKEN}}]

  - name: unit-tests
    uses: script:mstr/scripts/run_tests.py
    target: pool
    for_each: "{{TEST_SUITES}}"
    input_mapping: {SUITE: "{{ITEM}}", ARTIFACT: "{{ARTIFACT_URL}}"}
    depends_on: [build]                # required: consumes ARTIFACT_URL

  - name: smoke
    uses: skill:aba-smoke-check
    target: builder                    # same box as build — needs the built tree
    depends_on: [build]

  - name: publish
    uses: script:mstr/scripts/publish.py
    target: pool
    when: "{{ExecuteStatus}} == COMPLETED"
    depends_on: [unit-tests, smoke]
notification:
  enabled: true
  on_events: [COMPLETED, FAILED]
  email_enabled: true
concurrency: {group: nightly-aba, policy: cancel_previous}
```

Execution shape: `build` runs on the reserved builder. Then `unit-tests` fans out over
`TEST_SUITES` across up to 4 pool slots **while** `smoke` runs on the builder — they are
independent and land on different agents. `publish` waits for both.

Under modric's model, `smoke` and `unit-tests` would serialise if they shared a machine, and
the builder would be exclusively held even while idle. Under slot-based capacity, the builder
runs `smoke` in one of its slots and remains available for other executions' pool work.
