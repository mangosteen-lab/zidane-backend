"""The chat agent's loop, approval gate and tool surface."""
from __future__ import annotations

from app.core.chat import ChatAgent, ChatRecord
from app.core.llm.provider import LLMResult, StubProvider, ToolCall
from app.core.llm.tools import ToolContext, get_tool
from tests.conftest import make_agent


def chat_record(org_id: str = "o1") -> ChatRecord:
    return ChatRecord(chat_id="c1", org_id=org_id, owner="u1")


async def drain(agent: ChatAgent, chat: ChatRecord, text: str) -> list[dict]:
    events: list[dict] = []

    async def collect(event: dict) -> None:
        events.append(event)

    await agent.run_turn(chat, text, collect)
    return events


# ------------------------------------------------------------------- basic loop

async def test_a_plain_answer_ends_the_turn(box):
    provider = StubProvider()
    provider.queue_text("Three agents are online.")
    agent = ChatAgent(provider, box)

    events = await drain(agent, chat_record(), "how many agents?")
    assert [e["type"] for e in events] == ["assistant", "done"]


async def test_read_only_tools_run_without_approval(box, org_id):
    await box.agents.create(org_id, "u1", name="build-01", labels={"os": "linux"})
    provider = StubProvider()
    provider.queue(LLMResult(tool_calls=[ToolCall(id="t1", name="list_agents")]))
    provider.queue_text("You have one agent, build-01.")
    agent = ChatAgent(provider, box)

    chat = chat_record(org_id)
    events = await drain(agent, chat, "list my agents")
    kinds = [e["type"] for e in events]
    assert "tool_use" in kinds and "tool_result" in kinds and kinds[-1] == "done"
    assert chat.pending_approval is None
    tool_output = next(m for m in chat.messages if m.get("role") == "tool")
    assert "build-01" in tool_output["content"]


async def test_independent_read_only_tools_run_concurrently(box, org_id):
    provider = StubProvider()
    provider.queue(LLMResult(tool_calls=[
        ToolCall(id="t1", name="list_agents"),
        ToolCall(id="t2", name="list_workflows"),
        ToolCall(id="t3", name="list_scripts")]))
    provider.queue_text("Here is the summary.")
    agent = ChatAgent(provider, box)

    chat = chat_record(org_id)
    events = await drain(agent, chat, "give me an overview")
    assert sum(1 for e in events if e["type"] == "tool_result") == 3


# ---------------------------------------------------------------- approval gate

async def test_a_state_changing_tool_pauses_for_approval(box, org_id):
    provider = StubProvider()
    provider.queue(LLMResult(
        text="I'll create that script.",
        tool_calls=[ToolCall(id="t1", name="create_script",
                             input={"name": "check.sh", "content": "echo ok"})]))
    agent = ChatAgent(provider, box)

    chat = chat_record(org_id)
    events = await drain(agent, chat, "make me a healthcheck script")

    approval = next(e for e in events if e["type"] == "approval_required")
    assert approval["name"] == "create_script"
    assert chat.pending_approval["tool_call_id"] == "t1"
    # Nothing was created — the gate is the point.
    assert await box.scripts.get_by_name(org_id, "check.sh") is None


async def test_approving_runs_the_action_and_continues_the_loop(box, org_id):
    provider = StubProvider()
    provider.queue(LLMResult(tool_calls=[
        ToolCall(id="t1", name="create_script",
                 input={"name": "check.sh", "content": "echo ok"})]))
    agent = ChatAgent(provider, box)
    chat = chat_record(org_id)
    await drain(agent, chat, "make a script")

    provider.queue_text("Created check.sh.")
    events: list[dict] = []

    async def collect(event: dict) -> None:
        events.append(event)

    await agent.resume(chat, True, collect)

    assert chat.pending_approval is None
    assert await box.scripts.get_by_name(org_id, "check.sh") is not None
    assert [e["type"] for e in events][-1] == "done"


async def test_rejecting_tells_the_model_not_to_retry(box, org_id):
    provider = StubProvider()
    provider.queue(LLMResult(tool_calls=[
        ToolCall(id="t1", name="create_script",
                 input={"name": "nope.sh", "content": "echo no"})]))
    agent = ChatAgent(provider, box)
    chat = chat_record(org_id)
    await drain(agent, chat, "make a script")

    provider.queue_text("Understood, I won't create it.")
    await agent.resume(chat, False, lambda e: _noop(e))

    assert await box.scripts.get_by_name(org_id, "nope.sh") is None
    rejection = next(m for m in chat.messages
                     if m.get("role") == "tool" and m.get("is_error"))
    assert "Do not retry" in rejection["content"]


async def test_only_one_gated_action_per_turn(box, org_id):
    """Approving a queue of changes at once is how people approve things they did not
    read, so the second gated call is refused with an explanation."""
    provider = StubProvider()
    provider.queue(LLMResult(tool_calls=[
        ToolCall(id="t1", name="create_script",
                 input={"name": "a.sh", "content": "echo a"}),
        ToolCall(id="t2", name="create_script",
                 input={"name": "b.sh", "content": "echo b"})]))
    agent = ChatAgent(provider, box)
    chat = chat_record(org_id)
    events = await drain(agent, chat, "make two scripts")

    approvals = [e for e in events if e["type"] == "approval_required"]
    assert len(approvals) == 1
    skipped = next(m for m in chat.messages
                   if m.get("role") == "tool" and m.get("tool_call_id") == "t2")
    assert "awaiting approval" in skipped["content"]


async def test_update_script_approval_carries_a_diff(box, org_id):
    record = await box.scripts.create(org_id, "local", "deploy.sh",
                                      "echo old\n", script_type="shell")
    provider = StubProvider()
    provider.queue(LLMResult(tool_calls=[
        ToolCall(id="t1", name="update_script",
                 input={"script_id": record.script_id, "content": "echo new\n"})]))
    agent = ChatAgent(provider, box)

    chat = chat_record(org_id)
    events = await drain(agent, chat, "update it")
    approval = next(e for e in events if e["type"] == "approval_required")
    assert "-echo old" in approval["diff"]
    assert "+echo new" in approval["diff"]


async def test_full_access_skips_the_gate(box, org_id):
    provider = StubProvider()
    provider.queue(LLMResult(tool_calls=[
        ToolCall(id="t1", name="create_script",
                 input={"name": "fast.sh", "content": "echo fast"})]))
    provider.queue_text("Done.")
    agent = ChatAgent(provider, box, full_access=True)

    chat = chat_record(org_id)
    await drain(agent, chat, "make it")
    assert chat.pending_approval is None
    assert await box.scripts.get_by_name(org_id, "fast.sh") is not None


# ----------------------------------------------------------------------- tools

async def test_config_map_tool_returns_keys_but_never_secret_values(box, org_id):
    from app.core.config_maps import ConfigEntry

    await box.config_maps.create(org_id, "local", "creds", [
        ConfigEntry(key="URL", value="https://example.com"),
        ConfigEntry(key="TOKEN", value="super-secret-abc", sensitive=True)])

    output = await get_tool("list_config_maps").handler(
        ToolContext(org_id=org_id, user_id="u1", box=box), {})
    assert "TOKEN" in output
    assert "super-secret-abc" not in output


async def test_rendered_task_tool_never_leaks_env_values(rig, org_id):
    from tests.conftest import workflow

    box = rig["box"]
    make_agent(box.registry, "a1")
    definition = workflow({
        "name": "secretish",
        "inputs": [{"key": "TOKEN", "default": "tok-abcdef123"}],
        "targets": [{"name": "pool", "selector": {"os": "linux"}}],
        "steps": [{"name": "a", "uses": "inline", "script_content": "x",
                   "target": "pool", "input_mapping": {"API_TOKEN": "{{TOKEN}}"}}]})
    execution = await rig["engine"].launch(definition, {}, owner="u1")
    await rig["engine"].wait(execution.execution_id, timeout=10)
    task = (await box.tasks.list_for_execution(execution.execution_id))[0]

    output = await get_tool("get_rendered_task").handler(
        ToolContext(org_id="o1", user_id="u1", box=box), {"task_id": task.task_id})
    assert "API_TOKEN" in output
    assert "tok-abcdef123" not in output


async def test_unknown_tool_is_reported_rather_than_crashing(box, org_id):
    provider = StubProvider()
    provider.queue(LLMResult(tool_calls=[ToolCall(id="t1", name="delete_everything")]))
    provider.queue_text("That tool does not exist.")
    agent = ChatAgent(provider, box)

    chat = chat_record(org_id)
    events = await drain(agent, chat, "do something bad")
    assert [e["type"] for e in events][-1] == "done"
    error = next(m for m in chat.messages if m.get("is_error"))
    assert "Unknown tool" in error["content"]


async def test_a_failing_tool_reports_to_the_model_instead_of_raising(box, org_id):
    provider = StubProvider()
    provider.queue(LLMResult(tool_calls=[
        ToolCall(id="t1", name="get_execution", input={"execution_id": "nope"})]))
    provider.queue_text("That execution does not exist.")
    agent = ChatAgent(provider, box)

    chat = chat_record(org_id)
    events = await drain(agent, chat, "check it")
    assert [e["type"] for e in events][-1] == "done"


# ----------------------------------------------------------------- compaction

async def test_compaction_keeps_the_tail_self_contained(box, org_id):
    provider = StubProvider()
    agent = ChatAgent(provider, box)
    chat = chat_record(org_id)
    # A long history whose split point would otherwise land on a tool result.
    for index in range(40):
        chat.messages.append({"role": "user", "content": f"question {index}"})
        chat.messages.append({"role": "assistant", "content": "",
                              "tool_calls": [{"id": f"c{index}", "name": "list_agents",
                                              "input": {}}]})
        chat.messages.append({"role": "tool", "tool_call_id": f"c{index}",
                              "name": "list_agents", "content": "[]"})

    provider.queue_text("Earlier: the user was auditing agents.")
    provider.queue_text("ok")
    await drain(agent, chat, "and now?")

    assert chat.messages[0]["role"] == "user"
    assert "Summary of earlier conversation" in chat.messages[0]["content"]
    # The kept tail must not begin with an orphaned tool result.
    assert chat.messages[1]["role"] != "tool"


async def _noop(event: dict) -> None:
    return None
