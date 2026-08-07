"""The execution engine — dependency-driven concurrent scheduler.

Shape of a run:

    launch()  resolve refs -> validate -> concurrency policy -> reserve sticky targets
              -> status RUNNING -> _run() as a background task
    _run()    repeatedly: find steps whose dependencies are satisfied, start them all
              concurrently, wait for the first to finish, fold its outputs into
              execution state, repeat
    _run_step()  evaluate `when`, expand `for_each`, run the resulting tasks bounded by
                 the target's `count`
    _run_task()  place on an agent, claim a slot, dispatch, stream, retry per policy

Two things differ from modric and are the reason this file exists rather than a port:

* Steps are bounded by **agent slots**, not by exclusive machine ownership (D1), so
  independent steps on the same capacity-10 box overlap.
* `for_each` expands **lazily**, when the step becomes ready, so a step can fan out over a
  list produced by an upstream step. modric expands up front, which only works when the
  list is a workflow input.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
import uuid
from dataclasses import asdict
from typing import Any

from app.core import markers as marker_parser
from app.core.executions import (
    COMPLETED,
    FAILED,
    LOST,
    QUEUED,
    RUNNING,
    SCHEDULED,
    SKIPPED,
    SUCCESS_STATUSES,
    TERMINATED,
    Attempt,
    ExecutionRecord,
    ExecutionRepository,
    TaskRecord,
    TaskRepository,
)
from app.core.logstore import LogBroadcaster, LogStore
from app.core.notifications import NotificationContext, Notifier
from app.core.registry import AgentRegistry, AgentSession, SlotResult
from app.core.scripts import ScriptRecord, ScriptRepository
from app.core.substitution import condition_met, expand_list, mask_secrets, render, resolve_inputs
from app.core.validation import effective_selector, validate_workflow
from app.core.workflows import RetrySpec, StepSpec, WorkflowRecord

logger = logging.getLogger("zidane.engine")

# Synthetic step name for the notification channel, so it appears in the execution
# graph and gets a real log like any other step.
NOTIFICATION_STEP = "__notification__"


class LaunchError(RuntimeError):
    """Raised when an execution cannot be created (validation, concurrency, refs)."""

    def __init__(self, message: str, details: Any = None):
        super().__init__(message)
        self.details = details


class ExecutionEngine:
    def __init__(self, *, registry: AgentRegistry, gateway: Any, log_store: LogStore,
                 broadcaster: LogBroadcaster, execution_repo: ExecutionRepository,
                 task_repo: TaskRepository, script_repo: ScriptRepository,
                 config_map_resolver: Any = None, resolver: Any = None,
                 workflow_repo: Any = None, notifier: Notifier | None = None,
                 skill_runtime: Any = None, leases: Any = None,
                 user_email_resolver: Any = None,
                 unschedulable_timeout: int = 1800,
                 placement_poll_interval: float = 1.0,
                 dispatch_grace_seconds: int = 60,
                 max_concurrent_executions: int = 200):
        self._registry = registry
        self._gateway = gateway
        self._log_store = log_store
        self._broadcaster = broadcaster
        self._executions = execution_repo
        self._tasks = task_repo
        self._scripts = script_repo
        self._config_maps = config_map_resolver
        self._resolver = resolver
        self._workflows = workflow_repo
        self._skills = skill_runtime
        self._leases = leases
        self._notifier = notifier or Notifier()
        self._user_email = user_email_resolver
        self._unschedulable_timeout = unschedulable_timeout
        self._poll = placement_poll_interval
        self._grace = dispatch_grace_seconds
        self._max_concurrent = max_concurrent_executions

        self._runs: dict[str, asyncio.Task] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._cancelled: set[str] = set()
        # command_id -> routing + accumulation for streamed output
        self._routes: dict[str, dict[str, Any]] = {}
        self._events: dict[str, LogBroadcaster] = {}
        self._execution_events = LogBroadcaster()

    # ================================================================ public

    async def launch(self, workflow: WorkflowRecord, inputs: dict[str, str], *,
                     owner: str, trigger: dict[str, Any] | None = None,
                     validate: bool = True) -> ExecutionRecord:
        resolved, frozen_refs = await self._resolve_steps(workflow)
        if validate:
            result = validate_workflow(
                workflow,
                resource_labels={name: script.required_labels
                                 for name, script in resolved.items() if script},
                known_refs=None)
            if not result.valid:
                raise LaunchError("workflow is not valid", result.to_dict())

        merged_inputs = self._merge_inputs(workflow, inputs)

        active = await self._executions.find(
            {"org_id": workflow.org_id, "status": {"$in": [RUNNING, SCHEDULED]}})
        if len(active) >= self._max_concurrent:
            raise LaunchError(
                f"org is at its concurrent execution limit ({self._max_concurrent}); "
                f"the execution stays queued")

        group = workflow.concurrency.group
        if group:
            conflict = await self._apply_concurrency_policy(workflow, group)
            if conflict is not None:
                return conflict

        execution = await self._executions.create(
            org_id=workflow.org_id, owner=owner, workflow_id=workflow.workflow_id,
            workflow_name=workflow.name, inputs=merged_inputs,
            state=dict(workflow.state), trigger=trigger or {"kind": "manual"},
            concurrency_group=group,
            workflow_snapshot_sha=_snapshot_sha(workflow),
            resolved_refs=frozen_refs,
            step_status={step.name: QUEUED for step in workflow.steps})

        self._runs[execution.execution_id] = asyncio.create_task(
            self._run(execution, workflow, resolved))
        return execution

    async def cancel(self, execution_id: str) -> bool:
        execution = await self._executions.get(execution_id)
        if execution is None or execution.terminal:
            return False
        self._cancelled.add(execution_id)
        for task in await self._tasks.list_for_execution(execution_id):
            if task.status == RUNNING and task.agent_id and task.current_command_id:
                await self._gateway.send_kill(task.agent_id, task.current_command_id)
        run = self._runs.get(execution_id)
        if run is not None:
            run.cancel()
        return True

    async def wait(self, execution_id: str, timeout: float = 300.0) -> ExecutionRecord | None:
        """Block until an execution reaches a terminal status. Test and API helper."""
        run = self._runs.get(execution_id)
        if run is not None:
            try:
                await asyncio.wait_for(asyncio.shield(run), timeout)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                pass
        return await self._executions.get(execution_id)

    def subscribe_execution(self, execution_id: str) -> asyncio.Queue:
        return self._execution_events.subscribe(execution_id)

    def unsubscribe_execution(self, execution_id: str, queue: asyncio.Queue) -> None:
        self._execution_events.unsubscribe(execution_id, queue)

    # ======================================================= gateway sink

    async def handle_log_chunk(self, msg: dict[str, Any]) -> None:
        command_id = msg.get("command_id")
        route = self._routes.get(command_id or "")
        if route is None:
            return
        data = mask_secrets(msg.get("data", ""), route["secrets"])
        if not data:
            return
        await self._log_store.append(route["execution_id"], route["task_index"], data)
        route["bytes"] += len(data)
        # Backstop marker harvesting: the agent parses markers and reports them in
        # COMMAND_DONE, but an older agent may not, and this keeps that path working.
        route["markers"].merge(marker_parser.parse_text(data))
        self._broadcaster.publish(route["task_id"], {
            "type": "chunk", "stream": msg.get("stream", "stdout"),
            "seq": msg.get("seq", 0), "data": data})

    async def handle_agent_offline(self, agent_id: str) -> None:
        """Fail every task we believe is running on an agent that just went away.

        The dispatch future is failed rather than left to time out, so a step whose
        machine was rebooted retries in seconds instead of after its full timeout.
        """
        for task in await self._tasks.list_for_agent(agent_id, [RUNNING, SCHEDULED]):
            command_id = task.current_command_id
            if not command_id:
                continue
            self._registry.resolve_anywhere(agent_id, command_id, {
                "type": "COMMAND_DONE", "command_id": command_id, "status": LOST,
                "exit_code": -1, "error": f"agent {agent_id} went offline"})

    # ================================================================ run

    async def _run(self, execution: ExecutionRecord, workflow: WorkflowRecord,
                   resolved: dict[str, ScriptRecord | None],
                   first_index: int = 0) -> None:
        execution.status = RUNNING
        execution.started_at = time.time()
        await self._save_execution(execution)

        counter = _Counter(first_index)
        failing = False
        try:
            if not await self._reserve_sticky_targets(execution, workflow):
                await self._finish(execution, FAILED,
                                   "could not reserve an agent for every sticky target",
                                   workflow, counter)
                return

            running: dict[asyncio.Task, str] = {}
            while True:
                if execution.execution_id in self._cancelled:
                    failing = True
                if not failing:
                    for step in self._ready_steps(execution, workflow):
                        execution.step_status[step.name] = RUNNING
                        task = asyncio.create_task(
                            self._run_step(execution, workflow, step,
                                           resolved.get(step.name), counter))
                        running[task] = step.name
                    await self._save_execution(execution)

                if not running:
                    break

                done, _ = await asyncio.wait(running, return_when=asyncio.FIRST_COMPLETED)
                for finished in done:
                    step_name = running.pop(finished)
                    status = await self._collect_step(execution, workflow,
                                                      step_name, finished)
                    if status not in SUCCESS_STATUSES:
                        step = workflow.step(step_name)
                        if step is None or not step.continue_on_error:
                            failing = True
                await self._save_execution(execution)

            for name, status in execution.step_status.items():
                if status in {QUEUED, RUNNING}:
                    execution.step_status[name] = SKIPPED

            if execution.execution_id in self._cancelled:
                await self._finish(execution, TERMINATED, "cancelled by user", workflow, counter)
            elif failing:
                await self._finish(execution, FAILED,
                                   execution.error or "a step failed",
                                   workflow, counter)
            else:
                await self._finish(execution, COMPLETED, "", workflow, counter)
        except asyncio.CancelledError:
            await self._finish(execution, TERMINATED, "cancelled", workflow, counter)
            raise
        except Exception as exc:  # noqa: BLE001 - never leave an execution wedged in RUNNING
            logger.exception("execution crashed",
                             extra={"execution_id": execution.execution_id})
            await self._finish(execution, FAILED, f"engine error: {exc}",
                               workflow, counter)
        finally:
            await self._release_reservations(execution)
            self._runs.pop(execution.execution_id, None)
            self._cancelled.discard(execution.execution_id)

    def _ready_steps(self, execution: ExecutionRecord,
                     workflow: WorkflowRecord) -> list[StepSpec]:
        """A step is ready once every dependency is terminal-and-satisfied.

        A FAILED dependency satisfies its dependents only when that step declared
        `continue_on_error` — otherwise the run is already unwinding.
        """
        ready: list[StepSpec] = []
        for step in workflow.steps:
            if execution.step_status.get(step.name) != QUEUED:
                continue
            satisfied = True
            for dependency in step.depends_on:
                status = execution.step_status.get(dependency, QUEUED)
                if status in SUCCESS_STATUSES:
                    continue
                upstream = workflow.step(dependency)
                if status == FAILED and upstream is not None and upstream.continue_on_error:
                    continue
                satisfied = False
                break
            if satisfied:
                ready.append(step)
        return ready

    async def _collect_step(self, execution: ExecutionRecord, workflow: WorkflowRecord,
                            step_name: str, finished: asyncio.Task) -> str:
        try:
            status, outputs, notify = finished.result()
        except asyncio.CancelledError:
            status, outputs, notify = TERMINATED, {}, []
        except Exception as exc:  # noqa: BLE001
            logger.exception("step %s crashed", step_name,
                             extra={"execution_id": execution.execution_id})
            status, outputs, notify = FAILED, {}, [f"step {step_name} error: {exc}"]
            execution.error = execution.error or str(exc)

        execution.step_status[step_name] = status
        execution.state.update(outputs)
        if notify:
            execution.notify_message = "\n".join(
                filter(None, [execution.notify_message, *notify]))
        return status

    # =============================================================== steps

    async def _run_step(self, execution: ExecutionRecord, workflow: WorkflowRecord,
                        step: StepSpec, script: ScriptRecord | None,
                        counter: "_Counter") -> tuple[str, dict[str, str], list[str]]:
        context = self._context(execution)

        if step.ref_kind == "skill":
            if not condition_met(step.when, context):
                return SKIPPED, {}, []
            return await self._run_skill_step(execution, workflow, step, counter)

        if not condition_met(step.when, context):
            logger.info("step %s skipped by condition", step.name,
                        extra={"execution_id": execution.execution_id})
            return SKIPPED, {}, []

        items: list[str | None] = [None]
        if step.for_each:
            expanded = expand_list(render(step.for_each, context))
            if not expanded:
                # An empty fan-out is a skip, not a failure: "run this for every module
                # that changed" legitimately has nothing to do some days.
                return SKIPPED, {}, []
            items = list(expanded)

        target = workflow.target(step.target) if step.target else None
        selector, _ = effective_selector(
            workflow, step, script.required_labels if script else None)
        limit = max(1, target.count if target else len(items))
        semaphore = asyncio.Semaphore(limit)

        async def run_one(index: int, item: str | None) -> TaskRecord:
            async with semaphore:
                task = TaskRecord(
                    task_id=str(uuid.uuid4()), org_id=execution.org_id,
                    execution_id=execution.execution_id, step_name=step.name,
                    task_index=counter.next(), selector=dict(selector),
                    for_each_item=item,
                    for_each_index=index if step.for_each else None)
                await self._tasks.save(task)
                return await self._run_task(execution, workflow, step, script, task)

        results = await asyncio.gather(
            *(run_one(index, item) for index, item in enumerate(items)))

        outputs: dict[str, str] = {}
        notify: list[str] = []
        for task in results:
            outputs.update(task.outputs)
            if task.progress_text:
                notify.append(task.progress_text)
            if task.status not in SUCCESS_STATUSES:
                execution.error = execution.error or task.error
        # A fanned-out step is only as good as its worst task.
        failed = next((t.status for t in results if t.status not in SUCCESS_STATUSES), None)
        return failed or COMPLETED, outputs, notify

    async def _run_skill_step(self, execution: ExecutionRecord,
                              workflow: WorkflowRecord, step: StepSpec,
                              counter: "_Counter") -> tuple[str, dict[str, str], list[str]]:
        """Run a skill's compiled plan as a sub-graph under one workflow step.

        The plan's steps become real tasks with real logs, but the workflow graph still
        shows the skill as a single node — which is how the user thinks about it. Plan
        outputs land in a local scope and only what the step's `output_mapping` names is
        promoted into execution state, so a skill cannot silently scribble over it.
        """
        skill = await self._skills.resolve_skill(execution.org_id, step.ref_name)
        if skill is None:
            return FAILED, {}, [f"skill {step.ref_name!r} disappeared"]
        try:
            plan = await self._skills.plan_for(execution.org_id, execution.owner, skill)
        except Exception as exc:  # noqa: BLE001 - surfaced as a step failure
            logger.warning("skill %s could not be planned: %s", skill.name, exc,
                           extra={"execution_id": execution.execution_id})
            execution.error = execution.error or str(exc)
            return FAILED, {}, [str(exc)]

        base_context = self._context(execution)
        base_context.update(resolve_inputs(step.input_mapping, base_context))
        scope: dict[str, str] = dict(base_context)
        done: dict[str, str] = {}

        # Plan steps are a DAG; run each wave concurrently, same contract as the
        # workflow scheduler one level up.
        remaining = {s.name: s for s in plan.steps}
        while remaining:
            ready = [s for s in remaining.values()
                     if all(d in done for d in s.depends_on)]
            if not ready:
                return FAILED, {}, [f"skill {skill.name!r} plan has an unsatisfiable "
                                    f"dependency among {sorted(remaining)}"]

            async def run_one(plan_step: Any) -> TaskRecord:
                sub = StepSpec(
                    name=f"{step.name}:{plan_step.name}",
                    uses=(f"script:{plan_step.script_ref}"
                          if plan_step.kind == "ref" else "inline"),
                    target=step.target,
                    script_type=plan_step.script_type,
                    script_content=plan_step.script_content,
                    timeout=plan_step.timeout or step.timeout,
                    input_mapping=dict(plan_step.input_mapping),
                    output_mapping=dict(plan_step.output_mapping),
                    config_maps=list(step.config_maps),
                    retry=step.retry)
                sub_script = None
                if plan_step.kind == "ref":
                    sub_script = await self._resolve_script(execution.org_id,
                                                            plan_step.script_ref)
                    if sub_script is None:
                        raise LaunchError(
                            f"skill {skill.name!r} references {plan_step.script_ref!r} "
                            f"which no longer resolves")
                selector, _ = effective_selector(
                    workflow, sub,
                    sub_script.required_labels if sub_script else skill.required_labels)
                task = TaskRecord(
                    task_id=str(uuid.uuid4()), org_id=execution.org_id,
                    execution_id=execution.execution_id, step_name=sub.name,
                    task_index=counter.next(), selector=dict(selector))
                await self._tasks.save(task)
                # The plan step reads from the skill's local scope, not global state.
                saved_state, execution.state = execution.state, scope
                try:
                    return await self._run_task(execution, workflow, sub, sub_script, task)
                finally:
                    execution.state = saved_state

            try:
                results = await asyncio.gather(*(run_one(s) for s in ready))
            except LaunchError as exc:
                return FAILED, {}, [str(exc)]

            for plan_step, task in zip(ready, results):
                remaining.pop(plan_step.name, None)
                done[plan_step.name] = task.status
                scope.update(task.outputs)
                if task.status not in SUCCESS_STATUSES:
                    execution.error = execution.error or task.error
                    return task.status, {}, [task.error]

        promoted = {state_key: scope[output_name]
                    for output_name, state_key in (step.output_mapping or {}).items()
                    if output_name in scope}
        if not step.output_mapping:
            # No explicit mapping: promote whatever the skill declared as an output.
            promoted = {str(o.get("key")): scope[str(o.get("key"))]
                        for o in skill.frontmatter.outputs
                        if str(o.get("key")) in scope}
        return COMPLETED, promoted, []

    async def _resolve_script(self, org_id: str, ref: str) -> ScriptRecord | None:
        if self._resolver is not None:
            hit = await self._resolver.try_resolve(org_id, ref, default_kind="script")
            if hit is not None:
                return hit.record
        return await self._scripts.get_by_name(org_id, ref.rsplit("/", 1)[-1])

    # =============================================================== tasks

    async def _run_task(self, execution: ExecutionRecord, workflow: WorkflowRecord,
                        step: StepSpec, script: ScriptRecord | None,
                        task: TaskRecord) -> TaskRecord:
        retry = step.retry
        deadline = time.time() + self._unschedulable_timeout
        target = workflow.target(step.target) if step.target else None
        sticky = bool(target and target.sticky)

        for attempt_number in range(1, max(1, retry.max_attempts) + 1):
            if execution.execution_id in self._cancelled:
                return await self._fail_task(task, TERMINATED, "execution cancelled")

            command_id = str(uuid.uuid4())
            session = await self._claim_agent(execution, task, sticky, target,
                                              command_id, deadline)
            if session is None:
                message = await self._registry.explain(task.selector, execution.org_id)
                return await self._fail_task(task, FAILED, message)

            attempt = Attempt(attempt=attempt_number, command_id=command_id,
                              agent_id=session.agent_id, status=RUNNING,
                              started_at=time.time())
            task.attempts.append(attempt)
            task.agent_id = session.agent_id
            task.agent_name = session.name
            task.status = RUNNING
            task.started_at = task.started_at or time.time()

            if self._leases is not None:
                # Held for the life of the attempt; its expiry is what tells the
                # reconciler this replica died mid-task.
                await self._leases.acquire(task.task_id)
            payload, secrets = await self._build_command(
                execution, workflow, step, script, task, session, command_id,
                attempt_number)
            task.rendered = {
                "script_type": payload["script_type"],
                "content_sha": hashlib.sha256(
                    payload["script_content"].encode()).hexdigest(),
                "args": list(payload["args"]),
                # Keys only. Values are never persisted, which is what makes this record
                # safe to show in the UI and hand to the chat agent.
                "env_keys": sorted(set(payload["env"]) | set(payload.get("secret_env", {}))),
            }
            await self._tasks.save(task)
            self._publish_execution_event(execution, "task", task)

            self._routes[command_id] = {
                "execution_id": execution.execution_id, "task_id": task.task_id,
                "task_index": task.task_index, "secrets": secrets,
                "markers": marker_parser.MarkerResult(), "bytes": 0}

            result = await self._dispatch(session, payload, step.timeout)
            route = self._routes.pop(command_id, None)
            if self._leases is not None:
                await self._leases.release(task.task_id)
            if not sticky:
                await self._registry.release_slot(session.agent_id, command_id)

            status = str(result.get("status", FAILED)).upper()
            attempt.status = status
            attempt.exit_code = result.get("exit_code")
            attempt.error = result.get("error", "")
            attempt.finished_at = time.time()

            await self._apply_result(task, step, result, route)

            if status == COMPLETED:
                task.status = COMPLETED
                task.finished_at = time.time()
                await self._finalize_task(execution, task)
                return task

            retryable = (status in {s.upper() for s in retry.on}
                         and attempt_number < max(1, retry.max_attempts)
                         and execution.execution_id not in self._cancelled)
            if not retryable:
                task.status = status if status in {TERMINATED, LOST} else FAILED
                task.error = attempt.error or f"task {status.lower()}"
                task.finished_at = time.time()
                await self._finalize_task(execution, task)
                return task

            logger.info("retrying step %s (attempt %d/%d) after %s",
                        step.name, attempt_number + 1, retry.max_attempts, status,
                        extra={"execution_id": execution.execution_id,
                               "task_id": task.task_id})
            task.status = QUEUED
            await self._tasks.save(task)
            await asyncio.sleep(retry.backoff_seconds)

        return await self._fail_task(task, FAILED, "exhausted retries")

    async def _dispatch(self, session: AgentSession, payload: dict[str, Any],
                        timeout: int) -> dict[str, Any]:
        try:
            future = await self._gateway.send_execute(session.agent_id, payload)
        except Exception as exc:  # noqa: BLE001
            return {"status": LOST, "exit_code": -1, "error": f"dispatch failed: {exc}"}
        try:
            return await asyncio.wait_for(future, timeout + self._grace)
        except asyncio.TimeoutError:
            # The agent enforces the script timeout itself; reaching here means the agent
            # stopped answering, so kill defensively and treat the task as lost.
            await self._gateway.send_kill(session.agent_id, payload["command_id"])
            return {"status": LOST, "exit_code": -1,
                    "error": f"no response from agent within {timeout + self._grace}s"}
        except asyncio.CancelledError:
            await self._gateway.send_kill(session.agent_id, payload["command_id"])
            return {"status": TERMINATED, "exit_code": -1, "error": "cancelled"}
        except Exception as exc:  # noqa: BLE001
            return {"status": FAILED, "exit_code": -1, "error": str(exc)}

    async def _apply_result(self, task: TaskRecord, step: StepSpec,
                            result: dict[str, Any], route: dict[str, Any] | None) -> None:
        """Fold a command result into the task, routing outputs through output_mapping."""
        reported = {str(k): str(v) for k, v in (result.get("outputs") or {}).items()}
        harvested = route["markers"] if route else marker_parser.MarkerResult()
        emitted = {**harvested.outputs, **reported}  # agent-reported wins

        mapped: dict[str, str] = {}
        for output_name, state_key in (step.output_mapping or {}).items():
            if output_name in emitted:
                mapped[state_key] = emitted[output_name]
        # An emitted key with no explicit mapping still lands in state under its own
        # name — otherwise every `@zidane:set` would need a matching output_mapping entry.
        for key, value in emitted.items():
            mapped.setdefault(key, value)
        task.outputs = mapped

        notify = list(result.get("notify") or []) or harvested.notify
        if notify:
            task.progress_text = notify[-1]
        task.artifacts = list(result.get("artifacts") or harvested.artifacts)
        if harvested.progress is not None:
            task.progress = harvested.progress
        task.error = result.get("error", "") or task.error

    async def _finalize_task(self, execution: ExecutionRecord, task: TaskRecord) -> None:
        task.log_ref = (await self._log_store.finalize(
            execution.execution_id, task.task_index)).to_dict()
        if task.status == COMPLETED:
            task.progress = 100
        await self._tasks.save(task)
        self._broadcaster.close(task.task_id)
        self._publish_execution_event(execution, "task", task)

    async def _fail_task(self, task: TaskRecord, status: str, error: str) -> TaskRecord:
        task.status = status
        task.error = error
        task.finished_at = time.time()
        await self._tasks.save(task)
        self._broadcaster.close(task.task_id)
        return task

    # ========================================================== placement

    async def _claim_agent(self, execution: ExecutionRecord, task: TaskRecord,
                           sticky: bool, target: Any, command_id: str,
                           deadline: float) -> AgentSession | None:
        """Find an agent and take a slot.

        Sticky targets run inside the slot reserved at launch, so they do not claim a
        second one — otherwise a sticky target with count=1 would consume two slots.
        """
        if sticky and target is not None:
            reserved = execution.reservations.get(target.name) or []
            while time.time() < deadline:
                # The reservation already holds the slot, so the only thing to wait for is
                # the agent being connected — e.g. across an agent restart mid-execution.
                sessions = []
                for reserved_id in reserved:
                    found = self._registry.get(reserved_id)
                    if found is None:
                        # The reserved agent may have reconnected to a peer replica.
                        found = await self._registry.pick_agent(
                            {}, execution.org_id, pinned_agent_id=reserved_id)
                    if found is not None:
                        sessions.append(found)
                if sessions:
                    sessions.sort(key=lambda s: s.in_flight)
                    return sessions[0]
                await asyncio.sleep(self._poll)
            return None

        excluded: set[str] = set()
        while time.time() < deadline:
            session = await self._registry.pick_agent(
                task.selector, execution.org_id, exclude=excluded)
            if session is None:
                excluded.clear()  # everything was busy; re-look after a pause
                await asyncio.sleep(self._poll)
                continue
            outcome = await self._registry.claim_slot(session.agent_id, command_id)
            if outcome is SlotResult.OK:
                return session
            excluded.add(session.agent_id)
        return None

    async def _reserve_sticky_targets(self, execution: ExecutionRecord,
                                      workflow: WorkflowRecord) -> bool:
        """All-or-nothing reservation of every sticky target.

        Partial reservation is never held: a workflow that grabs one agent and then waits
        for a second would deadlock against another execution doing the reverse.
        """
        sticky = [t for t in workflow.targets if t.sticky]
        if not sticky:
            return True
        deadline = time.time() + self._unschedulable_timeout
        while time.time() < deadline:
            claimed: list[tuple[str, str]] = []
            reservations: dict[str, list[str]] = {}
            ok = True
            for target in sticky:
                agents: list[str] = []
                excluded = {agent_id for agent_id, _ in claimed}
                for _ in range(target.count):
                    session = await self._registry.pick_agent(
                        target.selector, execution.org_id, exclude=excluded)
                    if session is None:
                        ok = False
                        break
                    key = f"sticky:{execution.execution_id}:{target.name}:{session.agent_id}"
                    if await self._registry.claim_slot(session.agent_id, key) is not SlotResult.OK:
                        excluded.add(session.agent_id)
                        continue
                    claimed.append((session.agent_id, key))
                    excluded.add(session.agent_id)
                    agents.append(session.agent_id)
                if not ok or len(agents) < target.count:
                    ok = False
                    break
                reservations[target.name] = agents
            if ok:
                execution.reservations = reservations
                await self._save_execution(execution)
                return True
            for agent_id, key in claimed:
                await self._registry.release_slot(agent_id, key)
            await asyncio.sleep(self._poll)
        return False

    async def _release_reservations(self, execution: ExecutionRecord) -> None:
        for target_name, agents in (execution.reservations or {}).items():
            for agent_id in agents:
                await self._registry.release_slot(
                    agent_id,
                    f"sticky:{execution.execution_id}:{target_name}:{agent_id}")

    # ============================================================ commands

    async def _build_command(self, execution: ExecutionRecord, workflow: WorkflowRecord,
                             step: StepSpec, script: ScriptRecord | None,
                             task: TaskRecord, session: AgentSession, command_id: str,
                             attempt_number: int) -> tuple[dict[str, Any], list[str]]:
        context = self._context(execution)
        if task.for_each_item is not None:
            context["ITEM"] = task.for_each_item
            context["ITEM_INDEX"] = str(task.for_each_index or 0)

        builtins = self._builtins(execution, workflow, task, session, attempt_number)
        context.update(builtins)

        env = {**builtins, **resolve_inputs(step.input_mapping, context)}
        if task.for_each_item is not None:
            env["ITEM"] = task.for_each_item
            env["ITEM_INDEX"] = str(task.for_each_index or 0)

        config_env, secret_env, secret_values = await self._resolve_config_maps(
            execution, step)
        env.update(config_env)

        content = script.content if script is not None else step.script_content
        script_type = script.script_type if script is not None else step.script_type
        timeout = step.timeout or (script.default_timeout if script else 1800)
        target = workflow.target(step.target) if step.target else None

        payload = {
            "command_id": command_id,
            "execution_id": execution.execution_id,
            "task_id": task.task_id,
            "task_index": task.task_index,
            "script_type": script_type,
            # `{{...}}` is rendered here; `${...}` is left for the agent's shell, which is
            # what keeps ported scripts working unchanged.
            "script_content": render(content, context),
            "args": [render(a, context) for a in step.args],
            "env": {k: str(v) for k, v in env.items()},
            "secret_env": secret_env,
            "redact": secret_values,
            "workdir_mode": "sticky" if (target and target.sticky) else "ephemeral",
            "workdir_key": f"exec-{execution.execution_id}",
            "timeout": timeout,
            "marker_prefix": marker_parser.MARKER_PREFIX,
        }
        return payload, secret_values

    async def _resolve_config_maps(
            self, execution: ExecutionRecord, step: StepSpec,
    ) -> tuple[dict[str, str], dict[str, str], list[str]]:
        """Bind config-map keys into the step env only.

        Returns `(plain_env, secret_env, secret_values)`. The split matters: everything in
        `secret_env` is registered in the agent's redaction table, so putting a
        non-sensitive value there would blank out legitimate log output (a registry URL
        becoming `***` helps nobody and hides real information).

        Neither kind is ever written to execution state or persisted on the task — state
        is exported to git, logged, and shown in the UI.
        """
        if self._config_maps is None or not step.config_maps:
            return {}, {}, []
        plain: dict[str, str] = {}
        secret: dict[str, str] = {}
        secret_values: list[str] = []
        for binding in step.config_maps:
            entries = await self._config_maps(execution.org_id, binding.name)
            if entries is None:
                logger.warning("config-map %s not found", binding.name,
                               extra={"execution_id": execution.execution_id})
                continue
            for config_key, env_name in binding.keys.items():
                entry = entries.get(config_key)
                if entry is None:
                    continue
                if entry.get("sensitive"):
                    secret[env_name] = entry["value"]
                    if entry["value"]:
                        secret_values.append(entry["value"])
                else:
                    plain[env_name] = entry["value"]
        return plain, secret, secret_values

    def _builtins(self, execution: ExecutionRecord, workflow: WorkflowRecord,
                  task: TaskRecord, session: AgentSession,
                  attempt_number: int) -> dict[str, str]:
        values = {
            "ZIDANE_EXECUTION_ID": execution.execution_id,
            "ZIDANE_TASK_ID": task.task_id,
            "ZIDANE_TASK_INDEX": str(task.task_index),
            "ZIDANE_ATTEMPT": str(attempt_number),
            "ZIDANE_STEP_NAME": task.step_name,
            "ZIDANE_WORKFLOW_NAME": workflow.name,
            "AGENT_ID": session.agent_id,
            "AGENT_NAME": session.name,
            "AGENT_IP": session.ip,
            "AGENT_HOSTNAME": session.hostname,
            "AGENT_VERSION": str(session.agent_version),
            "MACHINE_VERSION": str(session.machine_version),
            "ExecuteStatus": execution.execute_status,
            "NotifyMessage": execution.notify_message,
        }
        # Sticky targets are addressable by name, so a step can reach its peers.
        # Named rather than positional (modric's MACHINE_<idx>_IP) so reordering the
        # targets list does not silently repoint a binding.
        for target_name, agents in (execution.reservations or {}).items():
            reserved = self._registry.get(agents[0]) if agents else None
            if reserved is None:
                continue
            prefix = f"TARGET_{_slug(target_name)}"
            values[f"{prefix}_ID"] = reserved.agent_id
            values[f"{prefix}_IP"] = reserved.ip
            values[f"{prefix}_HOSTNAME"] = reserved.hostname
            values[f"{prefix}_VERSION"] = str(reserved.machine_version)
        return values

    def _context(self, execution: ExecutionRecord) -> dict[str, str]:
        return {**execution.inputs, **execution.state,
                "ExecuteStatus": execution.execute_status,
                "NotifyMessage": execution.notify_message}

    # ============================================================== misc

    async def _resolve_steps(self, workflow: WorkflowRecord
                             ) -> tuple[dict[str, ScriptRecord | None], dict[str, str]]:
        """Resolve each step's `uses` to a concrete record, through the hub resolver.

        Returns the records plus a `step -> "hub/kind/name@script_id"` map that is frozen
        onto the execution. Re-prioritising hubs or re-importing a changed script cannot
        retroactively alter what a running or replayed execution did.
        """
        resolved: dict[str, ScriptRecord | None] = {}
        frozen: dict[str, str] = {}
        for step in workflow.steps:
            kind = step.ref_kind
            if kind == "inline":
                resolved[step.name] = None
                continue
            if kind == "skill":
                if self._skills is None:
                    raise LaunchError(
                        f"step {step.name!r} uses a skill but no skill runtime is "
                        f"configured on this backend")
                skill = await self._skills.resolve_skill(workflow.org_id, step.ref_name)
                if skill is None:
                    raise LaunchError(f"step {step.name!r} references unknown skill "
                                      f"{step.ref_name!r}")
                resolved[step.name] = None      # the plan supplies the scripts
                frozen[step.name] = f"skill:{skill.name}@{skill.skill_id}"
                continue

            record = None
            if self._resolver is not None:
                hit = await self._resolver.try_resolve(
                    workflow.org_id, step.uses, default_kind="script")
                if hit is not None:
                    record = hit.record
                    frozen[step.name] = f"{hit.qualified}@{hit.record.script_id}"
                    if hit.ambiguous_in:
                        logger.warning(
                            "ambiguous ref %s resolved to hub %s (also in %s)",
                            step.uses, hit.hub_name, ", ".join(hit.ambiguous_in),
                            extra={"org_id": workflow.org_id})
            if record is None:
                name = step.ref_name.rsplit("/", 1)[-1]
                record = await self._scripts.get_by_name(workflow.org_id, name)
                if record is not None:
                    frozen[step.name] = f"{name}@{record.script_id}"
            if record is None:
                raise LaunchError(f"step {step.name!r} references unknown script "
                                  f"{step.ref_name!r}")
            resolved[step.name] = record
        return resolved, frozen

    def _merge_inputs(self, workflow: WorkflowRecord,
                      inputs: dict[str, str]) -> dict[str, str]:
        merged: dict[str, str] = {}
        missing: list[str] = []
        for parameter in workflow.inputs:
            if parameter.key in inputs and str(inputs[parameter.key]) != "":
                merged[parameter.key] = str(inputs[parameter.key])
            elif parameter.default:
                merged[parameter.key] = parameter.default
            elif parameter.required:
                missing.append(parameter.key)
            else:
                merged[parameter.key] = ""
        if missing:
            raise LaunchError(f"missing required input(s): {', '.join(sorted(missing))}")
        # Extra inputs are kept: an API caller may seed state a step reads directly.
        for key, value in inputs.items():
            merged.setdefault(key, str(value))
        return merged

    async def _apply_concurrency_policy(self, workflow: WorkflowRecord,
                                        group: str) -> ExecutionRecord | None:
        """Returns a terminal record when the policy says this run should not proceed."""
        active = await self._executions.active_in_group(workflow.org_id, group)
        if not active:
            return None
        policy = workflow.concurrency.policy
        if policy == "skip":
            return await self._executions.create(
                org_id=workflow.org_id, owner="", workflow_id=workflow.workflow_id,
                workflow_name=workflow.name, status=SKIPPED,
                concurrency_group=group, finished_at=time.time(),
                error=f"concurrency group {group!r} already has a running execution")
        if policy == "cancel_previous":
            for execution in active:
                await self.cancel(execution.execution_id)
        # "queue" falls through: the new execution starts and contends for agent slots,
        # which is the natural queue in a slot-based fleet.
        return None

    async def _finish(self, execution: ExecutionRecord, status: str, error: str,
                     workflow: WorkflowRecord | None = None,
                     counter: "_Counter | None" = None) -> None:
        execution.status = status
        execution.execute_status = status
        execution.error = error or execution.error
        execution.finished_at = time.time()
        await self._save_execution(execution)
        # Notifications run *after* the status is set, so ExecuteStatus and
        # NotifyMessage are populated for the script channel's env.
        if workflow is not None:
            await self._notify(execution, workflow, status, counter)
        logger.info("execution %s: %s", status, execution.workflow_name,
                    extra={"execution_id": execution.execution_id})
        self._execution_events.publish(execution.execution_id,
                                       {"type": "status", "status": status,
                                        "error": execution.error})
        self._execution_events.close(execution.execution_id)

    async def retry(self, execution_id: str) -> ExecutionRecord:
        """Re-run an execution from its first non-terminal step.

        Completed and skipped steps keep their outcome and their outputs stay in
        `execution.state`, so a two-hour build is not repeated to re-run the ten-second
        publish step that failed after it. This is why `tasks` stores per-attempt records
        rather than overwriting them.
        """
        execution = await self._executions.get(execution_id)
        if execution is None:
            raise LaunchError(f"execution {execution_id} not found")
        if not execution.terminal:
            raise LaunchError("execution is still running")
        if execution.status == COMPLETED:
            raise LaunchError("execution completed; there is nothing to retry")
        if self._workflows is None:
            raise LaunchError("engine has no workflow repository configured")
        workflow = await self._workflows.get(execution.workflow_id)
        if workflow is None:
            raise LaunchError(f"workflow {execution.workflow_id} no longer exists")

        tasks = await self._tasks.list_for_execution(execution_id)
        # Continue the task index rather than restarting it, so a retry's logs land in
        # fresh files instead of appending to the failed attempt's.
        next_index = max((t.task_index for t in tasks), default=-1) + 1
        for task in tasks:
            if task.status not in SUCCESS_STATUSES:
                await self._tasks.delete(task.task_id)

        for name, status in execution.step_status.items():
            if status not in SUCCESS_STATUSES or name == NOTIFICATION_STEP:
                execution.step_status[name] = QUEUED
        execution.step_status.pop(NOTIFICATION_STEP, None)
        execution.attempt += 1
        execution.status = RUNNING
        execution.error = ""
        execution.execute_status = ""
        execution.finished_at = 0.0
        execution.reservations = {}
        self._cancelled.discard(execution_id)
        await self._save_execution(execution)

        resolved, _ = await self._resolve_steps(workflow)
        self._runs[execution_id] = asyncio.create_task(
            self._run(execution, workflow, resolved, first_index=next_index))
        return execution

    # ======================================================= notifications

    async def _notify(self, execution: ExecutionRecord, workflow: WorkflowRecord,
                      status: str, counter: "_Counter | None") -> None:
        """Fire the workflow's notification channels.

        Every channel is best-effort: a build that succeeded must not be reported as
        failed because an SMTP server was down, so failures are logged and swallowed.
        """
        spec = workflow.notification
        if spec is None or not spec.enabled:
            return
        if status not in {event.upper() for event in spec.on_events}:
            return

        context = NotificationContext(
            execution_id=execution.execution_id, workflow_name=execution.workflow_name,
            status=status, error=execution.error,
            notify_message=execution.notify_message, inputs=dict(execution.inputs),
            state=dict(execution.state), step_status=dict(execution.step_status),
            started_at=execution.started_at, finished_at=execution.finished_at,
            url=self._notifier.execution_url(execution.execution_id))

        jobs = []
        if spec.email_enabled:
            recipient = ""
            if self._user_email is not None:
                recipient = await self._user_email(execution.owner) or ""
            jobs.append(self._notifier.send_email(recipient, context))
        if spec.webhook_url:
            url = render(spec.webhook_url, self._context(execution))
            jobs.append(self._notifier.send_webhook(url, context))
        if spec.script_ref and counter is not None:
            jobs.append(self._run_notification_script(execution, workflow, spec, counter))
        if jobs:
            await asyncio.gather(*jobs, return_exceptions=True)

    async def _run_notification_script(self, execution: ExecutionRecord,
                                       workflow: WorkflowRecord, spec: Any,
                                       counter: "_Counter") -> None:
        script = None
        if self._resolver is not None:
            hit = await self._resolver.try_resolve(execution.org_id, spec.script_ref,
                                                   default_kind="script")
            script = hit.record if hit is not None else None
        if script is None:
            script = await self._scripts.get_by_name(
                execution.org_id, spec.script_ref.rsplit("/", 1)[-1])
        if script is None:
            logger.warning("notification script %s did not resolve", spec.script_ref,
                           extra={"execution_id": execution.execution_id})
            return

        step = StepSpec(
            name=NOTIFICATION_STEP, uses=f"script:{spec.script_ref}",
            target=spec.target, timeout=spec.timeout,
            input_mapping=dict(spec.input_mapping), config_maps=list(spec.config_maps),
            retry=RetrySpec(max_attempts=1))
        selector, _ = effective_selector(workflow, step, script.required_labels)
        task = TaskRecord(
            task_id=str(uuid.uuid4()), org_id=execution.org_id,
            execution_id=execution.execution_id, step_name=NOTIFICATION_STEP,
            task_index=counter.next(), selector=dict(selector))
        await self._tasks.save(task)

        # A TERMINATED execution still notifies (that is usually the point), but the
        # cancel flag would make _run_task refuse immediately — clear it first, the
        # execution is already terminal.
        self._cancelled.discard(execution.execution_id)
        try:
            result = await self._run_task(execution, workflow, step, script, task)
            execution.step_status[NOTIFICATION_STEP] = result.status
        except Exception as exc:  # noqa: BLE001 - never change the outcome
            logger.warning("notification script failed: %s", exc,
                           extra={"execution_id": execution.execution_id})
            execution.step_status[NOTIFICATION_STEP] = FAILED
        await self._executions.save(execution)

    async def _save_execution(self, execution: ExecutionRecord) -> None:
        execution.updated_at = time.time()
        await self._executions.save(execution)
        self._execution_events.publish(execution.execution_id, {
            "type": "execution", "status": execution.status,
            "state": dict(execution.state), "step_status": dict(execution.step_status)})

    def _publish_execution_event(self, execution: ExecutionRecord,
                                 kind: str, task: TaskRecord) -> None:
        self._execution_events.publish(execution.execution_id, {
            "type": kind, "task_id": task.task_id, "step": task.step_name,
            "task_index": task.task_index, "status": task.status,
            "agent_id": task.agent_id, "agent_name": task.agent_name,
            "progress": task.progress})

    def _lock(self, execution_id: str) -> asyncio.Lock:
        return self._locks.setdefault(execution_id, asyncio.Lock())


class _Counter:
    def __init__(self, start: int = 0) -> None:
        self._value = start - 1
        self._lock = asyncio.Lock()

    def next(self) -> int:
        self._value += 1
        return self._value


def _slug(text: str) -> str:
    return "".join(c if c.isalnum() else "_" for c in text).upper().strip("_")


def _snapshot_sha(workflow: WorkflowRecord) -> str:
    """Hash of the exact definition that ran, so a historical execution stays explainable
    after the workflow is edited."""
    payload = json.dumps(
        {k: v for k, v in asdict(workflow).items()
         if k not in {"created_at", "updated_at", "dirty"}},
        sort_keys=True, default=str)
    return "sha256:" + hashlib.sha256(payload.encode()).hexdigest()
