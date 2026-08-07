# Zidane — Skills & LLM Integration

This is the part of Zidane that has no analogue in modric, and the part that carries the
product goal: *the user describes work in natural language and Zidane runs it.*

Three distinct LLM surfaces, deliberately separated:

| Surface | When the model runs | Determinism |
|---|---|---|
| **Skill compiler** | Once per (skill content × input schema × model) | Cached — same inputs, same plan |
| **Chat agent** | Interactively, per user turn | Non-deterministic by nature; state changes gated by approval |
| **Dynamic skill** | Every execution, inside the run | Non-deterministic; opt-in only |

---

## 1. Why compile, not interpret (D5)

The naive design calls an LLM every time a skill runs. That is wrong for an orchestration
system on three counts:

- **Non-reproducible.** The same nightly job would run different code each night. Debugging a
  failure that happened three weeks ago becomes impossible.
- **Expensive and slow.** A 20-step workflow with 5 skills pays 5 model round-trips before
  any work starts.
- **Unreviewable.** Nobody can approve what a job will do on production hosts if the answer is
  "whatever the model decides at 2 a.m."

So the default (`mode: compiled`) is: **the LLM is a build step, not a runtime.** A skill
compiles to a `CompiledPlan` — an ordinary list of script invocations that the existing
execution engine runs with no LLM involved. The plan is cached, versioned, diffable and
approvable. `mode: dynamic` exists for genuinely exploratory work (triage, investigation) and
is opt-in per skill.

---

## 2. The compiler

```
compile(skill, org, llm_config) -> CompiledPlan

cache_key = sha256(
    skill.content_sha      |   # SKILL.md frontmatter + body
    input_schema_sha       |   # declared inputs/outputs
    allowed_scripts_sha    |   # the referenceable script set, with their io
    llm_config.provider    |
    llm_config.model       |
    COMPILER_VERSION           # bumped when the prompt or output schema changes
)
```

A cache hit returns instantly with no model call. Any change to the skill, its allowed
scripts, the model, or the compiler prompt invalidates it — all four genuinely change the
output, and none of them changes without a human action.

### Compiler inputs

The prompt is assembled from:

1. The skill's frontmatter and body.
2. The **full signature** of every script in `allowed_scripts` — path, `required_labels`,
   `inputs`, `outputs`, and the first 40 lines of source (enough for the model to see the
   interface without paying for whole files).
3. The marker protocol and the substitution contract from
   [02-agent-protocol](02-agent-protocol.md) §4 and [03-scheduling](03-scheduling.md) §8.
4. The target platform, derived from `required_labels` (`os=linux` → bash/python available,
   `os=windows` → powershell).

### Compiler output — a constrained schema

The model must emit exactly this (enforced by structured output / tool-call schema, then
validated server-side; a schema violation is retried up to 3 times with the error fed back):

```jsonc
{
  "steps": [
    {"name": "find-old-logs",
     "kind": "inline",
     "script_type": 3,
     "script_content": "#!/usr/bin/env bash\nset -euo pipefail\n...",
     "input_mapping": {"LOG_DIR": "{{LOG_DIR}}", "DAYS": "{{DAYS}}"},
     "output_mapping": {"FILES": "FILES"},
     "depends_on": [],
     "timeout": 300},
    {"name": "ship",
     "kind": "ref",
     "script_ref": "mstr/scripts/s3_put.py",
     "input_mapping": {"PATHS": "{{FILES}}"},
     "depends_on": ["find-old-logs"]}
  ],
  "rationale": "One markdown paragraph explaining the decomposition, shown in the review UI."
}
```

### Server-side validation (runs before the plan is ever stored)

Non-negotiable, because this output becomes code executed on the user's machines:

1. **Ref whitelist** — every `kind: ref` must be in `allowed_scripts`. Anything else is a hard
   reject, no retry.
2. **DAG check** — acyclic; `depends_on` names must exist.
3. **Binding check** — every `{{KEY}}` traces to a declared input, a built-in, or an upstream
   step's output that is a transitive `depends_on` ancestor (the same rule as
   [03-scheduling](03-scheduling.md) §5).
4. **Output coverage** — the skill's declared `outputs` are all produced by some step.
5. **Syntax check** — `python -m py_compile`, `bash -n`, `powershell -NoProfile -Command
   {...}.Ast`, `ruby -c`, `perl -c` on inline content. Run in a throwaway sandbox container,
   never on an agent.
6. **Static hazard scan** — reject on `rm -rf /`, `mkfs`, `dd of=/dev/`, `:(){ :|:& };:`,
   `curl … | sh`, `Invoke-Expression (Invoke-WebRequest …)`, and any command reaching outside
   `$ZIDANE_WORKDIR` without a declared input path. Findings are *blocking* in `strict` mode
   and *warnings* shown in the review diff otherwise.
7. **Secret hygiene** — reject a plan that echoes a config-map key bound as sensitive
   (`echo $S3_TOKEN`, `Write-Host $env:S3_TOKEN`).

A plan that fails 1–4 is retried with the validator output appended to the prompt. Failures of
5–7 are reported to the user; they are not "try again" material.

### Approval gate

```
org.skill_policy:
  strict     -> plan.status must be APPROVED before any execution dispatches it (default for prod orgs)
  review     -> first execution requires approval; later cache hits run freely
  trusted    -> compiled plans run immediately; the diff is still recorded in the audit log
```

The review UI shows: the rationale, each step's script (syntax-highlighted), the hazard-scan
findings, and — for a recompile — a **diff against the previously approved plan**. Approving
records `approved_by` / `approved_at` in the audit log.

---

## 3. Dynamic skills

`mode: dynamic` runs a bounded agentic loop *during* the execution. Use for triage and
investigation, where the next step genuinely depends on what the previous one found.

Constraints, all enforced by the runner and not by the prompt:

- Only two tools: `run_script(script_ref, inputs)` restricted to `allowed_scripts`, and
  `finish(outputs)`.
- Hard caps: `max_steps` (default 8), wall-clock `timeout`, and a token budget from the org's
  LLM config.
- Every tool call becomes a **real task** with a real log — a dynamic skill is fully auditable
  after the fact, and its steps appear in the live execution graph as they are decided.
- No inline script generation at runtime. A dynamic skill composes existing scripts; it does
  not write new code onto a production host mid-run.

That last constraint is what keeps `dynamic` from being "an LLM with a shell on your fleet".

---

## 4. Natural language → workflow

The product goal path, in the chat UI:

```
user: "every night at 2am, build the ABA stack from main, run the smoke suite
       on a linux box, and email me if it fails"
   │
   ├─ 1. intent classification -> CREATE_WORKFLOW + CREATE_SCHEDULE
   ├─ 2. capability discovery: search the user's hubs for scripts/skills matching
   │     "build ABA", "smoke suite"; read their signatures and required_labels
   ├─ 3. fleet check: which labels exist in this org's agents? (so the generated
   │     selector matches something real — a workflow that can never be scheduled
   │     is the most common LLM failure here)
   ├─ 4. draft the workflow YAML (qualified refs only)
   ├─ 5. validate_workflow() — the same validator the API uses
   ├─ 6. show the user the YAML + a rendered graph + "1 agent matches `builder`"
   └─ 7. on approval: create the workflow, create the schedule, offer a dry run
```

Step 3 is the one most easily skipped and most responsible for unusable output. The
`list_agent_labels` tool exists specifically so the model selects from labels the fleet
actually has.

---

## 5. Chat agent

Ported from modric's `ChatAgent` — a provider-agnostic tool-calling loop over a persisted
`ChatRecord`, resumable across HTTP requests because all state (messages + `pending_approval`)
lives on the record. Events stream to the UI over SSE.

Keep as-is: the approval gate with a change **preview/diff** per state-changing tool; one
gated action per turn; concurrent execution of independent read-only tools; conversation
compaction (summarize older messages at a clean user-turn boundary rather than
front-truncating, so a long troubleshooting session does not lose the original goal).

### Tool surface

**Read-only** (never gated):

| Tool | Purpose |
|---|---|
| `list_workflows`, `get_workflow` | Browse definitions |
| `list_scripts`, `get_script`, `list_skills`, `get_skill` | Browse hub resources |
| `list_agents`, `list_agent_labels` | Fleet + available labels |
| `list_config_maps` | Config-map **keys** only — values are never exposed to the model |
| `list_executions`, `get_execution` | Which tasks failed, and why |
| `search_task_log(task_id, pattern)` | Grep a log — the primary triage tool |
| `get_task_log(task_id, tail)` | Short tail only |
| `get_rendered_task(task_id)` | Post-substitution script + `env_keys` (never values) |
| `compare_runs(execution_a, execution_b)` | Diff inputs/state/step outcomes |
| `check_script(type, content)` | Syntax check before proposing an edit |
| `validate_workflow(yaml)` | Graph + binding validation |

**State-changing** (approval-gated, with a diff preview):

`create_script`, `update_script`, `create_skill`, `update_skill`, `create_workflow`,
`update_workflow`, `create_config_map`, `set_config_map_value`, `create_schedule`,
`run_workflow`, `retry_execution`, `cancel_execution`, `run_command_on_agent`,
`set_agent_capacity`, `set_agent_labels`, `export_hub`.

### Prompt policy (the operational lessons worth keeping)

- Read real resources before answering; never guess.
- Secret config-map **values** are never available — only keys.
- Be frugal with context: never read a whole log. Triage order is
  `get_execution` → `search_task_log` on the FAILED task only → `get_rendered_task` when the
  failure smells like a bad `{{placeholder}}` → `compare_runs` when it used to work.
- `check_script` before create/update; `validate_workflow` after create/update and before run.
- After launching or retrying, `wait_for_execution` to observe the outcome.

### Access modes

`restricted` (default) gates every state-changing tool. `full_access` (per user, admin-granted,
audit-logged) runs them directly — for power users doing bulk edits. Both modes log every
action to `audit_log` with `actor: "llm"` and the initiating `user_id`.

---

## 6. Provider abstraction

```python
class LLMProvider(Protocol):
    async def complete(self, *, system: str, messages: list[dict],
                       tools: list[dict],
                       on_delta: Callable[[str], Awaitable[None]] | None = None,
                       response_schema: dict | None = None) -> LLMResult: ...
```

Implementations: `anthropic`, `openai`, `azure-openai`, `deepseek` (`bedrock` not built).
`deepseek` speaks the OpenAI chat-completions dialect, so it subclasses the OpenAI adapter
and changes only the base URL, the token-cap field (`max_tokens`, not
`max_completion_tokens`) and the error label; its default model is `deepseek-chat`, because
`deepseek-reasoner` cannot make the tool calls the compiler and the assistant depend on.
Messages are stored in a
**canonical** internal shape (`role` / `content` / `tool_calls` / `tool_call_id`) and adapted
per provider, so a user switching models keeps their chat history.

Default model: `claude-opus-5` for compilation and chat (the reasoning quality matters most
where the output becomes executable code); `claude-haiku-4-5` is offered for high-volume,
low-stakes calls such as intent classification and title generation.

Per-user key handling: `api_key_enc` is decrypted only in the request path, never logged, and
never sent to an agent. Token usage is metered per org for cost visibility.

---

## 7. Failure modes and their mitigations

| Failure | Mitigation |
|---|---|
| Model invents a script that does not exist | `allowed_scripts` whitelist; hard reject, no retry |
| Model writes a plausible but destructive command | Static hazard scan + approval gate + sandboxed syntax check |
| Model produces a selector no agent matches | `list_agent_labels` in the prompt; the launch-time unschedulable message names the mismatch |
| Model leaks a secret into a log | Secrets never enter the prompt; agent-side redaction is the backstop |
| Compilation cost grows unbounded | Content-hash cache; per-org token budget; cheap model for classification |
| Plan drifts after a hub import | `cache_key` includes the skill and allowed-script hashes — a change forces recompile and re-approval |
| Non-reproducible historical run | `executions.workflow_snapshot_sha` + `resolved_refs` pin exactly what ran |
