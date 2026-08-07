"""The chat agent: a resumable, approval-gated tool-calling loop.

Resumable across HTTP requests because *all* state lives on the `ChatRecord` (messages +
`pending_approval`). The API layer persists the record between calls, so a user can
approve an action minutes later — or from another tab — and the loop picks up exactly
where it paused.

Ported from modric's proven design, with its two hard-won rules kept:

* **One gated action per turn.** Approving a queue of four changes at once is how people
  approve things they did not read.
* **Compaction at a turn boundary.** Summarize older messages into one note and keep
  recent turns verbatim, rather than front-truncating — otherwise a long troubleshooting
  session loses the original goal while keeping the noise.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any, Awaitable, Callable

from app.core.audit import ACTOR_LLM
from app.core.llm.provider import LLMProvider
from app.core.llm.tools import ToolContext, get_tool, tool_specs
from app.core.repository import Repository

logger = logging.getLogger("zidane.chat")

EventCb = Callable[[dict[str, Any]], Awaitable[None]]

MAX_STEPS = 16               # safety cap on tool-loop iterations per turn
COMPACT_THRESHOLD = 60
COMPACT_KEEP = 20

COMPACT_SYSTEM = (
    "Summarize this assistant/tool conversation into a concise brief that preserves the "
    "user's goals, key findings, resource ids and names, and decisions made. Omit "
    "chit-chat. Write it as notes for continuing the work.")

SYSTEM_PROMPT = """\
You are Zidane's built-in assistant, embedded in the Zidane orchestration UI. You help the \
user author resources (scripts, skills, workflows — reuse existing ones where possible), \
schedule work, troubleshoot executions, and operate the agent fleet.

Use the tools to read the user's real resources before answering — never guess. Config-map \
secret values are not available to you; only their keys.

Be frugal with context. To troubleshoot a failed execution:
1. `get_execution` to see which steps FAILED and the error;
2. for the FAILED step only, `search_task_log` with a pattern like \
"error|exception|traceback|fatal" — do NOT read whole logs; use `get_task_log` only for a \
short tail;
3. if the failure looks like a bad or empty {{placeholder}}, `get_rendered_task` to see \
what actually ran;
4. if it used to work, `compare_runs` against the last good execution;
5. state the root cause and propose one concrete fix.

When authoring: call `check_script` before create/update, and `validate_workflow` after \
writing a definition and before running it. Before writing a selector, call \
`list_agent_labels` — a workflow whose selector matches no agent can never be scheduled, \
and that is the most common way generated definitions fail.

After you launch or retry something, call `wait_for_execution` to observe the outcome."""

RESTRICTED_TAIL = """

State-changing actions require the user's approval: when you call such a tool the UI shows \
exactly what you propose and runs it only once they approve. Request AT MOST ONE \
state-changing action per turn, and explain what you are about to do before calling it. \
Be concise; lead with the outcome."""

FULL_ACCESS_TAIL = """

You have full access and may create/update resources and run work directly without \
asking. Still explain what you are about to do before doing it, and lead with the \
outcome. Prefer minimal, targeted changes; avoid destructive ones. Be concise."""


@dataclass
class ChatRecord:
    chat_id: str
    org_id: str
    owner: str
    title: str = ""
    context: dict[str, Any] = field(default_factory=dict)
    messages: list[dict[str, Any]] = field(default_factory=list)
    pending_approval: dict[str, Any] | None = None
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def summary(self) -> dict[str, Any]:
        return {"chat_id": self.chat_id, "title": self.title or "(untitled)",
                "context": self.context, "messages": len(self.messages),
                "awaiting_approval": bool(self.pending_approval),
                "created_at": self.created_at, "updated_at": self.updated_at}


class ChatRepository(Repository[ChatRecord]):
    collection = "chats"
    key_field = "chat_id"

    def _decode(self, data: dict[str, Any]) -> ChatRecord:
        return ChatRecord(
            chat_id=data["chat_id"], org_id=data.get("org_id", ""),
            owner=data.get("owner", ""), title=data.get("title", ""),
            context=dict(data.get("context", {})),
            messages=[dict(m) for m in data.get("messages", [])],
            pending_approval=data.get("pending_approval"),
            created_at=data.get("created_at", time.time()),
            updated_at=data.get("updated_at", time.time()))

    async def create(self, org_id: str, owner: str, title: str = "",
                     context: dict[str, Any] | None = None) -> ChatRecord:
        return await self.save(ChatRecord(
            chat_id=str(uuid.uuid4()), org_id=org_id, owner=owner, title=title,
            context=dict(context or {})))

    async def list_for_user(self, org_id: str, owner: str) -> list[ChatRecord]:
        return await self.find({"org_id": org_id, "owner": owner},
                               sort_key=lambda c: c.updated_at, reverse=True)


class ChatAgent:
    def __init__(self, provider: LLMProvider, box: Any, *, full_access: bool = False,
                 max_tokens: int = 8192):
        self._provider = provider
        self._box = box
        self._full_access = full_access
        self._max_tokens = max_tokens

    def _system(self, chat: ChatRecord) -> str:
        prompt = SYSTEM_PROMPT + (FULL_ACCESS_TAIL if self._full_access
                                  else RESTRICTED_TAIL)
        if chat.context.get("execution_id"):
            prompt += (f"\n\nThe user opened this chat from execution "
                       f"{chat.context['execution_id']} — start by inspecting it.")
        if chat.context.get("agent_id"):
            prompt += (f"\n\nThe user opened this chat from agent "
                       f"{chat.context['agent_id']}.")
        return prompt

    # ------------------------------------------------------------------ turn
    async def run_turn(self, chat: ChatRecord, text: str, on_event: EventCb) -> None:
        await self._maybe_compact(chat)
        chat.messages.append({"role": "user", "content": text})
        if not chat.title:
            chat.title = text.strip().splitlines()[0][:60]
        await self._loop(chat, on_event)

    async def resume(self, chat: ChatRecord, approve: bool, on_event: EventCb) -> None:
        pending = chat.pending_approval
        chat.pending_approval = None
        if not pending:
            await self._loop(chat, on_event)
            return

        if approve:
            tool = get_tool(pending["name"])
            ctx = self._context(chat)
            try:
                result = await tool.handler(ctx, pending["input"])
                await self._audit(ctx, tool, pending["input"], "ok", result[:200])
            except Exception as exc:  # noqa: BLE001 - surfaced to the model
                logger.exception("tool %s failed", pending["name"])
                await self._audit(ctx, tool, pending["input"], "error", str(exc)[:200])
                result = f"Tool error: {exc}"
            chat.messages.append({"role": "tool", "tool_call_id": pending["tool_call_id"],
                                  "name": pending["name"], "content": result})
            await on_event({"type": "tool_result", "name": pending["name"], "ok": True})
        else:
            chat.messages.append({
                "role": "tool", "tool_call_id": pending["tool_call_id"],
                "name": pending["name"], "is_error": True,
                "content": "User rejected this action. Do not retry it; ask how they "
                           "would like to proceed."})
            audit = getattr(self._box, "audit", None)
            if audit is not None:
                # A rejection is a decision worth keeping: it is evidence the gate worked.
                await audit.record(
                    org_id=chat.org_id, action=f"chat.{pending['name']}",
                    actor_kind=ACTOR_LLM, actor_id=chat.owner, target_kind="tool",
                    target_name=pending["name"], outcome="denied",
                    detail="rejected by the user", payload=pending["input"])
            await on_event({"type": "tool_result", "name": pending["name"], "ok": False})
        await self._loop(chat, on_event)

    def _context(self, chat: ChatRecord) -> ToolContext:
        return ToolContext(org_id=chat.org_id, user_id=chat.owner, box=self._box)

    async def _maybe_compact(self, chat: ChatRecord) -> None:
        messages = chat.messages
        if len(messages) <= COMPACT_THRESHOLD:
            return
        split = max(1, len(messages) - COMPACT_KEEP)
        # Advance to a real user message so the kept tail is self-contained — never a
        # tool_result whose tool_use was just summarized away.
        while split < len(messages) and messages[split].get("role") != "user":
            split += 1
        if split >= len(messages):
            return
        try:
            result = await self._provider.complete(
                system=COMPACT_SYSTEM, tools=[],
                messages=[{"role": "user",
                           "content": _render_transcript(messages[:split])[-12000:]}],
                max_tokens=1024)
        except Exception:  # noqa: BLE001 - compaction is best-effort
            logger.exception("conversation compaction failed; leaving history intact")
            return
        summary = (result.text or "").strip() or "(summary unavailable)"
        chat.messages[:split] = [{"role": "user",
                                  "content": f"[Summary of earlier conversation]\n{summary}"}]

    async def _run_tool(self, ctx: ToolContext, name: str, tool: Any,
                        payload: dict[str, Any]) -> str:
        try:
            result = await tool.handler(ctx, payload)
            await self._audit(ctx, tool, payload, "ok", result[:200])
            return result
        except Exception as exc:  # noqa: BLE001 - the model sees and can react
            logger.exception("tool %s failed", name)
            await self._audit(ctx, tool, payload, "error", str(exc)[:200])
            return f"Tool error: {exc}"

    async def _audit(self, ctx: ToolContext, tool: Any, payload: dict[str, Any],
                     outcome: str, detail: str) -> None:
        """Record state-changing tool calls.

        `full_access` decides whether a human approves an action, never whether it is
        logged — so both paths land here identically, attributed to the user whose chat
        initiated it.
        """
        if not tool.requires_approval:
            return   # read-only tools would drown the trail
        audit = getattr(ctx.box, "audit", None)
        if audit is None:
            return
        await audit.record(
            org_id=ctx.org_id, action=f"chat.{tool.name}", actor_kind=ACTOR_LLM,
            actor_id=ctx.user_id, target_kind="tool", target_name=tool.name,
            outcome=outcome, detail=detail, payload=payload)

    async def _loop(self, chat: ChatRecord, on_event: EventCb) -> None:
        ctx = self._context(chat)

        async def on_delta(chunk: str) -> None:
            await on_event({"type": "assistant", "text": chunk})

        for _ in range(MAX_STEPS):
            result = await self._provider.complete(
                system=self._system(chat), messages=chat.messages,
                tools=tool_specs(self._full_access), on_delta=on_delta,
                max_tokens=self._max_tokens)
            for call in result.tool_calls:
                call.id = call.id or f"call_{uuid.uuid4().hex[:8]}"
            chat.messages.append({
                "role": "assistant", "content": result.text,
                "tool_calls": [{"id": c.id, "name": c.name, "input": c.input}
                               for c in result.tool_calls]})
            if not result.tool_calls:
                await on_event({"type": "done"})
                return

            pending_seen = False
            immediate: list[tuple[Any, Any]] = []
            for call in result.tool_calls:
                tool = get_tool(call.name)
                if tool is None:
                    chat.messages.append({"role": "tool", "tool_call_id": call.id,
                                          "name": call.name, "is_error": True,
                                          "content": f"Unknown tool {call.name}"})
                    continue
                summary = tool.summarize(dict(call.input))
                await on_event({"type": "tool_use", "name": call.name,
                                "summary": summary})
                gated = tool.requires_approval and not self._full_access
                if not gated:
                    immediate.append((call, tool))
                elif not pending_seen:
                    pending_seen = True
                    diff = ""
                    if tool.preview is not None:
                        try:
                            diff = await tool.preview(ctx, call.input)
                        except Exception:  # noqa: BLE001 - preview is best-effort
                            logger.exception("preview for %s failed", call.name)
                    chat.pending_approval = {
                        "tool_call_id": call.id, "name": call.name,
                        "input": call.input, "summary": summary, "diff": diff}
                    await on_event({"type": "approval_required", "tool_call_id": call.id,
                                    "name": call.name, "summary": summary,
                                    "input": call.input, "diff": diff})
                else:
                    # Another gated tool this turn: give it a result so the transcript
                    # stays valid, but do not run it. One approval at a time.
                    chat.messages.append({
                        "role": "tool", "tool_call_id": call.id, "name": call.name,
                        "is_error": True,
                        "content": "Skipped: another action is awaiting approval. "
                                   "Request this again afterward."})

            if immediate:
                outputs = await asyncio.gather(
                    *(self._run_tool(ctx, c.name, t, c.input) for c, t in immediate))
                for (call, _tool), output in zip(immediate, outputs):
                    chat.messages.append({"role": "tool", "tool_call_id": call.id,
                                          "name": call.name, "content": output})
                    await on_event({"type": "tool_result", "name": call.name,
                                    "ok": True})

            if pending_seen:
                return  # wait for the user's decision; resume() continues the loop

        await on_event({"type": "error",
                        "message": "Reached the tool-call limit for this turn."})


def _render_transcript(messages: list[dict[str, Any]]) -> str:
    lines: list[str] = []
    for message in messages:
        role = message.get("role")
        if role == "user":
            lines.append(f"User: {message.get('content', '')}")
        elif role == "assistant":
            if message.get("content"):
                lines.append(f"Assistant: {message['content']}")
            for call in message.get("tool_calls", []):
                arguments = json.dumps(call.get("input", {}), default=str)[:200]
                lines.append(f"Assistant called {call['name']}({arguments})")
        elif role == "tool":
            lines.append(f"Result of {message.get('name', '')}: "
                         f"{str(message.get('content', ''))[:300]}")
    return "\n".join(lines)
