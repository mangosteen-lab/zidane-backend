"""Tools the chat agent can call.

Two classes, and the split is the whole safety model:

* **read-only** tools run immediately and concurrently,
* **state-changing** tools are gated — the loop pauses, the UI shows the user exactly what
  is proposed (with a diff where one is computable), and the call runs only on approval.

Config-map *values* are never exposed to a tool, only keys. `get_rendered_task` returns
`env_keys` and never `env` — which is why that record was built that way.
"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

logger = logging.getLogger("zidane.llm.tools")

Handler = Callable[["ToolContext", dict[str, Any]], Awaitable[str]]
Preview = Callable[["ToolContext", dict[str, Any]], Awaitable[str]]


@dataclass
class ToolContext:
    org_id: str
    user_id: str
    box: Any
    role: str = "operator"


@dataclass
class Tool:
    name: str
    description: str
    schema: dict[str, Any]
    handler: Handler
    requires_approval: bool = False
    summarize: Callable[[dict[str, Any]], str] = field(
        default=lambda inp: json.dumps(inp, default=str)[:160])
    preview: Preview | None = None

    def spec(self) -> dict[str, Any]:
        return {"name": self.name, "description": self.description,
                "input_schema": self.schema}


_REGISTRY: dict[str, Tool] = {}


def register(tool: Tool) -> Tool:
    _REGISTRY[tool.name] = tool
    return tool


def get_tool(name: str) -> Tool | None:
    return _REGISTRY.get(name)


def tool_specs(full_access: bool = False) -> list[dict[str, Any]]:
    return [t.spec() for t in _REGISTRY.values()]


def _obj(**properties: Any) -> dict[str, Any]:
    required = [k for k, v in properties.items() if v.pop("_required", False)]
    return {"type": "object", "properties": properties, "required": required}


def _str(desc: str, required: bool = False) -> dict[str, Any]:
    return {"type": "string", "description": desc, "_required": required}


def _int(desc: str, default: int | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {"type": "integer", "description": desc}
    if default is not None:
        out["default"] = default
    return out


def _json(value: Any, limit: int = 6000) -> str:
    text = json.dumps(value, default=str, indent=2)
    if len(text) > limit:
        return text[:limit] + f"\n… truncated ({len(text)} chars total)"
    return text


# ============================================================== read-only tools

async def _list_agents(ctx: ToolContext, inp: dict[str, Any]) -> str:
    rows = []
    for record in await ctx.box.agents.list_for_org(ctx.org_id):
        session = ctx.box.registry.get(record.agent_id)
        rows.append({"agent_id": record.agent_id, "name": record.name,
                     "status": session.status.value if session else "OFFLINE",
                     "labels": record.labels, "capacity": record.capacity,
                     "in_flight": session.in_flight if session else 0})
    return _json(rows)


async def _list_agent_labels(ctx: ToolContext, inp: dict[str, Any]) -> str:
    return _json(await ctx.box.agents.distinct_labels(ctx.org_id))


async def _list_workflows(ctx: ToolContext, inp: dict[str, Any]) -> str:
    records = await ctx.box.workflows.list_for_org(ctx.org_id)
    return _json([{"workflow_id": w.workflow_id, "name": w.name,
                   "description": w.description,
                   "steps": [s.name for s in w.steps]} for w in records])


async def _get_workflow(ctx: ToolContext, inp: dict[str, Any]) -> str:
    record = await ctx.box.workflows.get(inp.get("workflow_id", ""))
    if record is None or record.org_id != ctx.org_id:
        return "workflow not found"
    return _json(record.to_dict())


async def _list_scripts(ctx: ToolContext, inp: dict[str, Any]) -> str:
    records = await ctx.box.scripts.list_for_org(ctx.org_id)
    return _json([{"script_id": s.script_id, "name": s.name, "path": s.path,
                   "required_labels": s.required_labels,
                   "inputs": [p.key for p in s.inputs],
                   "outputs": [p.key for p in s.outputs]} for s in records])


async def _get_script(ctx: ToolContext, inp: dict[str, Any]) -> str:
    record = await ctx.box.scripts.get(inp.get("script_id", ""))
    if record is None or record.org_id != ctx.org_id:
        record = await ctx.box.scripts.get_by_name(ctx.org_id, inp.get("name", ""))
    if record is None:
        return "script not found"
    return _json({**record.to_dict(), "content": record.content})


async def _list_skills(ctx: ToolContext, inp: dict[str, Any]) -> str:
    records = await ctx.box.skills.list_for_org(ctx.org_id)
    return _json([{"skill_id": s.skill_id, "name": s.name,
                   "description": s.description,
                   "mode": s.frontmatter.mode} for s in records])


async def _list_config_maps(ctx: ToolContext, inp: dict[str, Any]) -> str:
    """Keys only. Secret values are never available to the model — that is not a policy
    the prompt enforces, it is what this function returns."""
    records = await ctx.box.config_maps.list_for_org(ctx.org_id)
    return _json([{"name": c.name,
                   "keys": [{"key": e.key, "sensitive": e.sensitive,
                             "has_value": bool(e.value)} for e in c.entries]}
                  for c in records])


async def _list_executions(ctx: ToolContext, inp: dict[str, Any]) -> str:
    records = await ctx.box.executions.list_for_org(
        ctx.org_id, status=inp.get("status"), limit=int(inp.get("limit", 20)))
    return _json([{"execution_id": e.execution_id, "workflow": e.workflow_name,
                   "status": e.status, "error": e.error,
                   "started_at": e.started_at, "finished_at": e.finished_at}
                  for e in records])


async def _get_execution(ctx: ToolContext, inp: dict[str, Any]) -> str:
    execution = await ctx.box.executions.get(inp.get("execution_id", ""))
    if execution is None or execution.org_id != ctx.org_id:
        return "execution not found"
    tasks = await ctx.box.tasks.list_for_execution(execution.execution_id)
    return _json({
        "execution_id": execution.execution_id, "workflow": execution.workflow_name,
        "status": execution.status, "error": execution.error,
        "inputs": execution.inputs, "state": execution.state,
        "step_status": execution.step_status,
        "tasks": [{"task_id": t.task_id, "step": t.step_name, "status": t.status,
                   "agent": t.agent_name, "error": t.error,
                   "exit_code": t.attempts[-1].exit_code if t.attempts else None}
                  for t in tasks]})


async def _search_task_log(ctx: ToolContext, inp: dict[str, Any]) -> str:
    task = await ctx.box.tasks.get(inp.get("task_id", ""))
    if task is None or task.org_id != ctx.org_id:
        return "task not found"
    try:
        matches = await ctx.box.log_store.search(
            task.execution_id, task.task_index, inp.get("pattern", "error"),
            context=int(inp.get("context", 3)))
    except ValueError as exc:
        return f"invalid pattern: {exc}"
    return _json([m.to_dict() for m in matches[:20]])


async def _get_task_log(ctx: ToolContext, inp: dict[str, Any]) -> str:
    task = await ctx.box.tasks.get(inp.get("task_id", ""))
    if task is None or task.org_id != ctx.org_id:
        return "task not found"
    # Tail only. Handing a whole build log to a model is how a context window dies.
    return await ctx.box.log_store.tail(task.execution_id, task.task_index,
                                        int(inp.get("bytes", 4000)))


async def _get_rendered_task(ctx: ToolContext, inp: dict[str, Any]) -> str:
    task = await ctx.box.tasks.get(inp.get("task_id", ""))
    if task is None or task.org_id != ctx.org_id:
        return "task not found"
    return _json({"step": task.step_name, "selector": task.selector,
                  "agent": task.agent_name, "rendered": task.rendered,
                  "outputs": task.outputs, "error": task.error})


async def _compare_runs(ctx: ToolContext, inp: dict[str, Any]) -> str:
    first = await ctx.box.executions.get(inp.get("execution_a", ""))
    second = await ctx.box.executions.get(inp.get("execution_b", ""))
    if first is None or second is None:
        return "one or both executions not found"
    if first.org_id != ctx.org_id or second.org_id != ctx.org_id:
        return "one or both executions not found"
    keys = set(first.inputs) | set(second.inputs)
    return _json({
        "inputs_changed": {k: [first.inputs.get(k), second.inputs.get(k)]
                           for k in sorted(keys)
                           if first.inputs.get(k) != second.inputs.get(k)},
        "step_status": {k: [first.step_status.get(k), second.step_status.get(k)]
                        for k in sorted(set(first.step_status) | set(second.step_status))
                        if first.step_status.get(k) != second.step_status.get(k)},
        "workflow_changed": first.workflow_snapshot_sha != second.workflow_snapshot_sha,
    })


async def _check_script(ctx: ToolContext, inp: dict[str, Any]) -> str:
    from app.core.scripts import coerce_script_type, script_type_name

    script_type = coerce_script_type(inp.get("script_type", "shell"))
    if script_type_name(script_type) != "python":
        return f"no in-process checker for {script_type_name(script_type)}; not checked"
    try:
        compile(inp.get("content", ""), "<script>", "exec")
    except SyntaxError as exc:
        return f"syntax error line {exc.lineno}: {exc.msg}"
    return "ok"


async def _validate_workflow(ctx: ToolContext, inp: dict[str, Any]) -> str:
    import yaml

    from app.core.validation import validate_workflow

    raw = inp.get("workflow")
    if isinstance(raw, str):
        try:
            raw = yaml.safe_load(raw)
        except yaml.YAMLError as exc:
            return f"invalid YAML: {exc}"
    if not isinstance(raw, dict):
        return "provide the workflow as an object or a YAML string"
    record = ctx.box.workflows._decode(  # noqa: SLF001
        {**raw, "workflow_id": "draft", "org_id": ctx.org_id, "hub_id": "local"})
    agents = await ctx.box.agents.list_for_org(ctx.org_id)
    result = validate_workflow(record, agent_labels=[a.labels for a in agents])
    return _json(result.to_dict())


async def _wait_for_execution(ctx: ToolContext, inp: dict[str, Any]) -> str:
    execution = await ctx.box.engine.wait(inp.get("execution_id", ""),
                                          timeout=float(inp.get("timeout", 120)))
    if execution is None:
        return "execution not found"
    return _json({"status": execution.status, "error": execution.error,
                  "step_status": execution.step_status, "state": execution.state})


# ========================================================= state-changing tools

async def _create_script(ctx: ToolContext, inp: dict[str, Any]) -> str:
    record = await ctx.box.scripts.create(
        ctx.org_id, "local", inp["name"], inp["content"],
        script_type=inp.get("script_type", "shell"),
        description=inp.get("description", ""),
        required_labels=inp.get("required_labels") or {})
    return f"created script {record.name} ({record.script_id})"


async def _update_script(ctx: ToolContext, inp: dict[str, Any]) -> str:
    record = await ctx.box.scripts.get(inp.get("script_id", ""))
    if record is None or record.org_id != ctx.org_id:
        return "script not found"
    record.content = inp.get("content", record.content)
    record.dirty = True
    await ctx.box.scripts.save(record)
    return f"updated script {record.name}"


async def _preview_update_script(ctx: ToolContext, inp: dict[str, Any]) -> str:
    import difflib

    record = await ctx.box.scripts.get(inp.get("script_id", ""))
    if record is None:
        return ""
    return "\n".join(difflib.unified_diff(
        record.content.splitlines(), str(inp.get("content", "")).splitlines(),
        fromfile="current", tofile="proposed", lineterm=""))[:4000]


async def _create_workflow(ctx: ToolContext, inp: dict[str, Any]) -> str:
    import yaml

    raw = inp.get("workflow")
    if isinstance(raw, str):
        raw = yaml.safe_load(raw)
    if not isinstance(raw, dict):
        return "provide the workflow as an object or a YAML string"
    record = await ctx.box.workflows.create_from_dict(ctx.org_id, "local", raw)
    return f"created workflow {record.name} ({record.workflow_id})"


async def _preview_workflow(ctx: ToolContext, inp: dict[str, Any]) -> str:
    import yaml

    raw = inp.get("workflow")
    if isinstance(raw, str):
        return raw[:4000]
    return yaml.safe_dump(raw, sort_keys=False)[:4000]


async def _run_workflow(ctx: ToolContext, inp: dict[str, Any]) -> str:
    record = await ctx.box.workflows.get(inp.get("workflow_id", ""))
    if record is None or record.org_id != ctx.org_id:
        record = await ctx.box.workflows.get_by_name(ctx.org_id, inp.get("name", ""))
    if record is None:
        return "workflow not found"
    execution = await ctx.box.engine.launch(
        record, inp.get("inputs") or {}, owner=ctx.user_id,
        trigger={"kind": "chat", "by": ctx.user_id})
    return f"launched execution {execution.execution_id}"


async def _retry_execution(ctx: ToolContext, inp: dict[str, Any]) -> str:
    execution = await ctx.box.engine.retry(inp.get("execution_id", ""))
    return f"retrying execution {execution.execution_id} (attempt {execution.attempt})"


async def _cancel_execution(ctx: ToolContext, inp: dict[str, Any]) -> str:
    ok = await ctx.box.engine.cancel(inp.get("execution_id", ""))
    return "cancelled" if ok else "execution was already finished"


async def _set_agent_capacity(ctx: ToolContext, inp: dict[str, Any]) -> str:
    agent_id = inp.get("agent_id", "")
    record = await ctx.box.agents.get(agent_id)
    if record is None or record.org_id != ctx.org_id:
        return "agent not found"
    capacity = max(1, int(inp.get("capacity", 1)))
    await ctx.box.agents.touch(agent_id, capacity=capacity)
    session = ctx.box.registry.get(agent_id)
    if session is not None:
        session.capacity = capacity
        await ctx.box.gateway.push(agent_id, "SET_CAPACITY", capacity=capacity)
    return f"set capacity of {record.name} to {capacity}"


def _register_all() -> None:
    read_only: list[tuple[str, str, dict[str, Any], Handler]] = [
        ("list_agents", "List this org's agents with status, labels and capacity.",
         _obj(), _list_agents),
        ("list_agent_labels",
         "Every label key/value present in the fleet. Use this before writing a selector "
         "so it matches real agents.", _obj(), _list_agent_labels),
        ("list_workflows", "List workflows.", _obj(), _list_workflows),
        ("get_workflow", "Full definition of one workflow.",
         _obj(workflow_id=_str("workflow id", True)), _get_workflow),
        ("list_scripts", "List scripts with their declared inputs/outputs and labels.",
         _obj(), _list_scripts),
        ("get_script", "One script including its source.",
         _obj(script_id=_str("script id"), name=_str("script name")), _get_script),
        ("list_skills", "List skills.", _obj(), _list_skills),
        ("list_config_maps",
         "Config-map names and KEYS only. Secret values are never available.",
         _obj(), _list_config_maps),
        ("list_executions", "Recent executions.",
         _obj(status=_str("filter by status"), limit=_int("max rows", 20)),
         _list_executions),
        ("get_execution", "One execution with its per-step status and task list.",
         _obj(execution_id=_str("execution id", True)), _get_execution),
        ("search_task_log",
         "Grep one task's log. THE primary triage tool — use this instead of reading "
         "whole logs.",
         _obj(task_id=_str("task id", True),
              pattern=_str("regex, e.g. error|exception|traceback|fatal", True),
              context=_int("context lines", 3)), _search_task_log),
        ("get_task_log", "The tail of one task's log. Use only after search_task_log.",
         _obj(task_id=_str("task id", True), bytes=_int("tail size", 4000)),
         _get_task_log),
        ("get_rendered_task",
         "What a task actually ran after substitution: script hash, args and env KEY "
         "NAMES (never values).",
         _obj(task_id=_str("task id", True)), _get_rendered_task),
        ("compare_runs", "Diff two executions' inputs, step outcomes and definition.",
         _obj(execution_a=_str("first execution id", True),
              execution_b=_str("second execution id", True)), _compare_runs),
        ("check_script", "Syntax-check script content without saving it.",
         _obj(script_type=_str("python|shell|powershell|bat|ruby|perl", True),
              content=_str("script source", True)), _check_script),
        ("validate_workflow",
         "Validate a workflow definition: graph, bindings, selectors.",
         _obj(workflow={"description": "workflow object or YAML string"}),
         _validate_workflow),
        ("wait_for_execution", "Block until an execution finishes, then report it.",
         _obj(execution_id=_str("execution id", True), timeout=_int("seconds", 120)),
         _wait_for_execution),
    ]
    for name, description, schema, handler in read_only:
        register(Tool(name=name, description=description, schema=schema,
                      handler=handler))

    gated: list[tuple[str, str, dict[str, Any], Handler, Preview | None]] = [
        ("create_script", "Create a new script.",
         _obj(name=_str("file name including extension", True),
              content=_str("source", True),
              script_type=_str("python|shell|powershell|bat|ruby|perl"),
              description=_str("what it does"),
              required_labels={"type": "object",
                               "description": "labels an agent must have"}),
         _create_script, None),
        ("update_script", "Replace a script's content.",
         _obj(script_id=_str("script id", True), content=_str("new source", True)),
         _update_script, _preview_update_script),
        ("create_workflow", "Create a workflow from an object or YAML.",
         _obj(workflow={"description": "workflow object or YAML string"}),
         _create_workflow, _preview_workflow),
        ("run_workflow", "Launch a workflow.",
         _obj(workflow_id=_str("workflow id"), name=_str("workflow name"),
              inputs={"type": "object", "description": "input values"}),
         _run_workflow, None),
        ("retry_execution", "Retry a failed execution from its first failed step.",
         _obj(execution_id=_str("execution id", True)), _retry_execution, None),
        ("cancel_execution", "Cancel a running execution.",
         _obj(execution_id=_str("execution id", True)), _cancel_execution, None),
        ("set_agent_capacity", "Change how many tasks an agent runs concurrently.",
         _obj(agent_id=_str("agent id", True), capacity=_int("new capacity")),
         _set_agent_capacity, None),
    ]
    for name, description, schema, handler, preview in gated:
        register(Tool(name=name, description=description, schema=schema,
                      handler=handler, requires_approval=True, preview=preview))


_register_all()
