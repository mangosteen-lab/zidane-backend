from __future__ import annotations

import asyncio
import shutil
from pathlib import Path

import pytest

from app.core.engine import ExecutionEngine
from app.core.infrastructure import Infrastructure
from app.core.logstore import DiskLogStore
from app.core.registry import AgentRegistry, AgentSession
from app.core.workflows import WorkflowRepository
from app.dependencies import Container, set_container


@pytest.fixture
def log_root(tmp_path: Path) -> Path:
    root = tmp_path / "task_logs"
    root.mkdir()
    yield root
    shutil.rmtree(root, ignore_errors=True)


@pytest.fixture
async def box(log_root: Path):
    """A fully in-memory container: no Mongo, no Redis, disk logs under tmp.

    Exercises exactly the code paths the server uses — the repositories' in-memory
    fallback is a first-class path, not a test double.
    """
    container = Container(infrastructure=Infrastructure(),
                          log_store=DiskLogStore(log_root))
    await container.start()
    set_container(container)
    yield container
    await container.stop()
    set_container(None)


@pytest.fixture
async def org_id(box: Container) -> str:
    org = await box.orgs.create("test-org")
    return org.org_id


class FakeGateway:
    """Simulates agents: records dispatches, streams a log line, resolves the future."""

    def __init__(self, engine_holder: dict):
        self.dispatched: list[dict] = []
        self.killed: list[str] = []
        self._engine_holder = engine_holder
        self.behaviour: dict[str, list[dict]] = {}   # step name -> queued results
        self.delay: float = 0.0
        self.concurrent = 0
        self.max_concurrent = 0

    def script_for(self, step: str, results: list[dict]) -> None:
        self.behaviour[step] = list(results)

    async def send_execute(self, agent_id: str, payload: dict) -> asyncio.Future:
        self.dispatched.append({"agent_id": agent_id, **payload})
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        asyncio.create_task(self._respond(agent_id, payload, future))
        return future

    async def _respond(self, agent_id: str, payload: dict,
                       future: asyncio.Future) -> None:
        self.concurrent += 1
        self.max_concurrent = max(self.max_concurrent, self.concurrent)
        try:
            engine = self._engine_holder["engine"]
            await engine.handle_log_chunk({
                "command_id": payload["command_id"], "seq": 1, "stream": "stdout",
                "data": f"running {payload['env'].get('ZIDANE_STEP_NAME')}\n"})
            if self.delay:
                await asyncio.sleep(self.delay)
            step = payload["env"].get("ZIDANE_STEP_NAME", "")
            queue = self.behaviour.get(step)
            result = (queue.pop(0) if queue
                      else {"status": "COMPLETED", "exit_code": 0})
            result = {"command_id": payload["command_id"], **result}
        finally:
            self.concurrent -= 1
        if not future.done():
            future.set_result(result)

    async def send_kill(self, agent_id: str, command_id: str,
                        grace_seconds: int = 10) -> None:
        self.killed.append(command_id)


def make_agent(registry: AgentRegistry, agent_id: str, capacity: int = 4,
               labels: dict | None = None) -> AgentSession:
    session = AgentSession(agent_id=agent_id, org_id="o1", ws=object(), name=agent_id,
                           capacity=capacity, labels=labels or {"os": "linux"})
    registry.register(session)
    return session


@pytest.fixture
async def rig(box: Container, log_root):
    holder: dict = {}
    gateway = FakeGateway(holder)
    engine = ExecutionEngine(
        registry=box.registry, gateway=gateway, log_store=box.log_store,
        broadcaster=box.broadcaster, execution_repo=box.executions,
        task_repo=box.tasks, script_repo=box.scripts,
        resolver=box.resolver, workflow_repo=box.workflows,
        unschedulable_timeout=5, placement_poll_interval=0.02,
        dispatch_grace_seconds=2)
    holder["engine"] = engine
    return {"engine": engine, "gateway": gateway, "box": box}


def workflow(data: dict):
    return WorkflowRepository()._decode(
        {**data, "workflow_id": "w1", "org_id": "o1", "hub_id": "h1"})
