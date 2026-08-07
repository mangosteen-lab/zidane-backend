"""Provider-agnostic LLM interface.

Messages are stored in one **canonical** internal shape and adapted per provider, so a
user switching model or vendor keeps their chat history and their compiled plans stay
comparable.

Canonical message:
    {"role": "user"|"assistant"|"tool"|"system",
     "content": str,
     "tool_calls": [{"id", "name", "input"}],     # assistant only
     "tool_call_id": str, "name": str, "is_error": bool}   # tool only
"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Protocol

logger = logging.getLogger("zidane.llm")

DeltaCallback = Callable[[str], Awaitable[None]]


@dataclass
class ToolCall:
    id: str
    name: str
    input: dict[str, Any] = field(default_factory=dict)


@dataclass
class LLMResult:
    text: str = ""
    tool_calls: list[ToolCall] = field(default_factory=list)
    input_tokens: int = 0
    output_tokens: int = 0
    stop_reason: str = ""


class LLMError(RuntimeError):
    pass


class LLMProvider(Protocol):
    name: str

    async def complete(self, *, system: str, messages: list[dict[str, Any]],
                       tools: list[dict[str, Any]] | None = None,
                       on_delta: DeltaCallback | None = None,
                       response_schema: dict[str, Any] | None = None,
                       max_tokens: int = 8192,
                       temperature: float = 0.0) -> LLMResult: ...


# --------------------------------------------------------------------------- anthropic

class AnthropicProvider:
    name = "anthropic"

    def __init__(self, api_key: str, model: str = "claude-opus-5",
                 base_url: str = "", client: Any = None):
        self._api_key = api_key
        self._model = model
        self._base_url = (base_url or "https://api.anthropic.com").rstrip("/")
        self._client = client

    async def _http(self) -> Any:
        if self._client is None:
            import httpx

            self._client = httpx.AsyncClient(timeout=180.0)
        return self._client

    async def complete(self, *, system: str, messages: list[dict[str, Any]],
                       tools: list[dict[str, Any]] | None = None,
                       on_delta: DeltaCallback | None = None,
                       response_schema: dict[str, Any] | None = None,
                       max_tokens: int = 8192,
                       temperature: float = 0.0) -> LLMResult:
        payload: dict[str, Any] = {
            "model": self._model,
            "max_tokens": max_tokens,
            "temperature": temperature,
            "system": system,
            "messages": [_to_anthropic(m) for m in messages],
        }
        specs = list(tools or [])
        if response_schema is not None:
            # Structured output is expressed as a forced single-tool call, which is the
            # portable way to get a schema-valid object out of a chat model.
            specs.append({"name": "emit", "description": "Return the result.",
                          "input_schema": response_schema})
            payload["tool_choice"] = {"type": "tool", "name": "emit"}
        if specs:
            payload["tools"] = [{"name": t["name"], "description": t.get("description", ""),
                                 "input_schema": t.get("input_schema", t.get("schema", {}))}
                                for t in specs]

        client = await self._http()
        response = await client.post(
            f"{self._base_url}/v1/messages", json=payload,
            headers={"x-api-key": self._api_key,
                     "anthropic-version": "2023-06-01",
                     "content-type": "application/json"})
        if response.status_code >= 400:
            raise LLMError(f"anthropic {response.status_code}: {response.text[:400]}")
        data = response.json()

        result = LLMResult(
            stop_reason=data.get("stop_reason", ""),
            input_tokens=data.get("usage", {}).get("input_tokens", 0),
            output_tokens=data.get("usage", {}).get("output_tokens", 0))
        chunks: list[str] = []
        for block in data.get("content", []):
            if block.get("type") == "text":
                chunks.append(block.get("text", ""))
            elif block.get("type") == "tool_use":
                result.tool_calls.append(ToolCall(id=block.get("id", ""),
                                                  name=block.get("name", ""),
                                                  input=block.get("input", {}) or {}))
        result.text = "".join(chunks)
        if on_delta is not None and result.text:
            await on_delta(result.text)
        return result


def _to_anthropic(message: dict[str, Any]) -> dict[str, Any]:
    role = message.get("role")
    if role == "tool":
        return {"role": "user", "content": [{
            "type": "tool_result", "tool_use_id": message.get("tool_call_id", ""),
            "content": str(message.get("content", "")),
            **({"is_error": True} if message.get("is_error") else {})}]}
    if role == "assistant":
        content: list[dict[str, Any]] = []
        if message.get("content"):
            content.append({"type": "text", "text": message["content"]})
        for call in message.get("tool_calls", []):
            content.append({"type": "tool_use", "id": call["id"],
                            "name": call["name"], "input": call.get("input", {})})
        return {"role": "assistant", "content": content or [{"type": "text", "text": ""}]}
    return {"role": "user", "content": str(message.get("content", ""))}


# ----------------------------------------------------------------------------- openai

class OpenAIProvider:
    """Also the base for every OpenAI-compatible vendor (see DeepSeekProvider).

    The three class attributes below are the whole surface a compatible vendor needs to
    change: where to send it, what to call the token cap, and what to say in an error.
    """

    name = "openai"
    default_base_url = "https://api.openai.com"
    # OpenAI renamed this; compatible vendors overwhelmingly still take `max_tokens`.
    max_tokens_field = "max_completion_tokens"

    def __init__(self, api_key: str, model: str = "gpt-4o",
                 base_url: str = "", client: Any = None):
        self._api_key = api_key
        self._model = model
        self._base_url = (base_url or self.default_base_url).rstrip("/")
        self._client = client

    async def _http(self) -> Any:
        if self._client is None:
            import httpx

            self._client = httpx.AsyncClient(timeout=180.0)
        return self._client

    async def complete(self, *, system: str, messages: list[dict[str, Any]],
                       tools: list[dict[str, Any]] | None = None,
                       on_delta: DeltaCallback | None = None,
                       response_schema: dict[str, Any] | None = None,
                       max_tokens: int = 8192,
                       temperature: float = 0.0) -> LLMResult:
        wire: list[dict[str, Any]] = [{"role": "system", "content": system}]
        wire += [_to_openai(m) for m in messages]
        payload: dict[str, Any] = {"model": self._model, "messages": wire,
                                   self.max_tokens_field: max_tokens,
                                   "temperature": temperature}
        specs = list(tools or [])
        if response_schema is not None:
            specs.append({"name": "emit", "description": "Return the result.",
                          "input_schema": response_schema})
            payload["tool_choice"] = {"type": "function",
                                      "function": {"name": "emit"}}
        if specs:
            payload["tools"] = [{"type": "function", "function": {
                "name": t["name"], "description": t.get("description", ""),
                "parameters": t.get("input_schema", t.get("schema", {}))}}
                for t in specs]

        client = await self._http()
        response = await client.post(
            f"{self._base_url}/v1/chat/completions", json=payload,
            headers={"Authorization": f"Bearer {self._api_key}",
                     "Content-Type": "application/json"})
        if response.status_code >= 400:
            raise LLMError(f"{self.name} {response.status_code}: {response.text[:400]}")
        data = response.json()
        choice = (data.get("choices") or [{}])[0]
        message = choice.get("message", {})
        result = LLMResult(
            text=message.get("content") or "",
            stop_reason=choice.get("finish_reason", ""),
            input_tokens=data.get("usage", {}).get("prompt_tokens", 0),
            output_tokens=data.get("usage", {}).get("completion_tokens", 0))
        for call in message.get("tool_calls", []) or []:
            function = call.get("function", {})
            try:
                arguments = json.loads(function.get("arguments") or "{}")
            except ValueError:
                arguments = {}
            result.tool_calls.append(ToolCall(id=call.get("id", ""),
                                              name=function.get("name", ""),
                                              input=arguments))
        if on_delta is not None and result.text:
            await on_delta(result.text)
        return result


def _to_openai(message: dict[str, Any]) -> dict[str, Any]:
    role = message.get("role")
    if role == "tool":
        return {"role": "tool", "tool_call_id": message.get("tool_call_id", ""),
                "content": str(message.get("content", ""))}
    if role == "assistant" and message.get("tool_calls"):
        return {"role": "assistant", "content": message.get("content") or None,
                "tool_calls": [{"id": c["id"], "type": "function",
                                "function": {"name": c["name"],
                                             "arguments": json.dumps(c.get("input", {}))}}
                               for c in message["tool_calls"]]}
    return {"role": role or "user", "content": str(message.get("content", ""))}


# --------------------------------------------------------------------------- deepseek

class DeepSeekProvider(OpenAIProvider):
    """DeepSeek speaks the OpenAI chat-completions dialect, including tool calls, so the
    adapter above is reused wholesale.

    Two differences that matter:
      - it takes `max_tokens`, not OpenAI's newer `max_completion_tokens`;
      - `deepseek-reasoner` does not accept tool calls, and the compiler and the assistant
        both rely on them, so the default model is `deepseek-chat`.
    """

    name = "deepseek"
    default_base_url = "https://api.deepseek.com"
    max_tokens_field = "max_tokens"

    def __init__(self, api_key: str, model: str = "deepseek-chat",
                 base_url: str = "", client: Any = None):
        super().__init__(api_key, model or "deepseek-chat", base_url, client)


# ------------------------------------------------------------------------------ stub

class StubProvider:
    """Deterministic provider for tests and offline development.

    Not a mock bolted onto a test: it is a real implementation of the protocol that
    replays queued responses, which is what lets the compiler and chat suites run in CI
    without an API key.
    """

    name = "stub"

    def __init__(self, responses: list[LLMResult] | None = None):
        self.responses = list(responses or [])
        self.calls: list[dict[str, Any]] = []

    def queue(self, result: LLMResult) -> None:
        self.responses.append(result)

    def queue_object(self, payload: dict[str, Any]) -> None:
        self.responses.append(LLMResult(
            tool_calls=[ToolCall(id="call_1", name="emit", input=payload)]))

    def queue_text(self, text: str) -> None:
        self.responses.append(LLMResult(text=text))

    async def complete(self, *, system: str, messages: list[dict[str, Any]],
                       tools: list[dict[str, Any]] | None = None,
                       on_delta: DeltaCallback | None = None,
                       response_schema: dict[str, Any] | None = None,
                       max_tokens: int = 8192,
                       temperature: float = 0.0) -> LLMResult:
        self.calls.append({"system": system, "messages": list(messages),
                           "tools": [t["name"] for t in tools or []],
                           "schema": response_schema is not None})
        if not self.responses:
            raise LLMError("StubProvider has no queued response")
        result = self.responses.pop(0)
        if on_delta is not None and result.text:
            await on_delta(result.text)
        return result


def build_provider(provider: str, api_key: str, model: str,
                   base_url: str = "") -> LLMProvider:
    kind = (provider or "").lower()
    if kind in {"anthropic", "claude"}:
        return AnthropicProvider(api_key, model, base_url)
    if kind in {"openai", "azure-openai"}:
        return OpenAIProvider(api_key, model, base_url)
    if kind == "deepseek":
        return DeepSeekProvider(api_key, model, base_url)
    if kind == "stub":
        return StubProvider()
    raise LLMError(f"unknown LLM provider {provider!r}")
