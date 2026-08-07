"""Wire-format tests for the HTTP providers.

The request body is what breaks when a vendor is "OpenAI-compatible" but not quite, so
these assert on the exact payload and headers rather than on a mocked return value. A
recorded fake transport stands in for the network; no key, no calls out.
"""
from __future__ import annotations

import json

import httpx
import pytest

from app.core.llm.provider import (
    AnthropicProvider,
    DeepSeekProvider,
    LLMError,
    OpenAIProvider,
    build_provider,
)
from app.core.llm_config import DEFAULT_MODELS, PROVIDERS


def recorder(payload: dict, status: int = 200):
    """A fake httpx client that records the one request it is given."""
    seen: dict = {}

    async def handler(request: httpx.Request) -> httpx.Response:
        seen["url"] = str(request.url)
        seen["headers"] = dict(request.headers)
        seen["body"] = json.loads(request.content.decode())
        return httpx.Response(status, json=payload)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return client, seen


OPENAI_REPLY = {
    "choices": [{"message": {"content": "OK", "tool_calls": []},
                 "finish_reason": "stop"}],
    "usage": {"prompt_tokens": 3, "completion_tokens": 1},
}


async def test_deepseek_posts_the_openai_dialect_to_deepseek():
    client, seen = recorder(OPENAI_REPLY)
    provider = DeepSeekProvider("sk-test", client=client)
    result = await provider.complete(system="sys", messages=[{"role": "user",
                                                              "content": "ping"}])

    assert seen["url"] == "https://api.deepseek.com/v1/chat/completions"
    assert seen["headers"]["authorization"] == "Bearer sk-test"
    assert seen["body"]["model"] == "deepseek-chat"
    assert seen["body"]["messages"][0] == {"role": "system", "content": "sys"}
    assert result.text == "OK"
    assert (result.input_tokens, result.output_tokens) == (3, 1)


async def test_deepseek_sends_max_tokens_not_the_newer_openai_field():
    """DeepSeek rejects `max_completion_tokens`; OpenAI is the one that renamed it."""
    client, seen = recorder(OPENAI_REPLY)
    await DeepSeekProvider("sk-test", client=client).complete(
        system="s", messages=[{"role": "user", "content": "x"}], max_tokens=64)
    assert seen["body"]["max_tokens"] == 64
    assert "max_completion_tokens" not in seen["body"]

    client, seen = recorder(OPENAI_REPLY)
    await OpenAIProvider("sk-test", client=client).complete(
        system="s", messages=[{"role": "user", "content": "x"}], max_tokens=64)
    assert seen["body"]["max_completion_tokens"] == 64
    assert "max_tokens" not in seen["body"]


async def test_deepseek_carries_tools_and_forced_structured_output():
    """The skill compiler depends on both: a schema is emitted as a forced tool call."""
    client, seen = recorder({
        "choices": [{"message": {"content": None, "tool_calls": [
            {"id": "call_1", "type": "function",
             "function": {"name": "emit", "arguments": '{"steps": []}'}}]},
            "finish_reason": "tool_calls"}],
        "usage": {},
    })
    result = await DeepSeekProvider("sk-test", client=client).complete(
        system="s", messages=[{"role": "user", "content": "x"}],
        tools=[{"name": "list_agents", "description": "d", "input_schema": {}}],
        response_schema={"type": "object"})

    names = [t["function"]["name"] for t in seen["body"]["tools"]]
    assert names == ["list_agents", "emit"]
    assert seen["body"]["tool_choice"] == {"type": "function",
                                           "function": {"name": "emit"}}
    assert [(c.name, c.input) for c in result.tool_calls] == [("emit", {"steps": []})]


async def test_a_deepseek_error_is_labelled_deepseek():
    """A provider that mislabels its own errors sends people to the wrong dashboard."""
    client, _ = recorder({"error": {"message": "insufficient balance"}}, status=402)
    with pytest.raises(LLMError) as caught:
        await DeepSeekProvider("sk-test", client=client).complete(
            system="s", messages=[{"role": "user", "content": "x"}])
    assert str(caught.value).startswith("deepseek 402")


async def test_a_custom_base_url_still_wins():
    """Self-hosted and proxied deployments are the reason base_url exists."""
    client, seen = recorder(OPENAI_REPLY)
    await DeepSeekProvider("sk-test", base_url="https://proxy.internal/ds",
                           client=client).complete(
        system="s", messages=[{"role": "user", "content": "x"}])
    assert seen["url"] == "https://proxy.internal/ds/v1/chat/completions"


def test_deepseek_is_selectable_and_has_a_default_model():
    assert "deepseek" in PROVIDERS
    assert DEFAULT_MODELS["deepseek"] == "deepseek-chat"
    provider = build_provider("deepseek", "sk-test", "")
    assert isinstance(provider, DeepSeekProvider)
    assert provider.name == "deepseek"


def test_the_other_providers_still_route_where_they_did():
    assert isinstance(build_provider("anthropic", "k", ""), AnthropicProvider)
    assert isinstance(build_provider("openai", "k", ""), OpenAIProvider)
    assert not isinstance(build_provider("openai", "k", ""), DeepSeekProvider)
    with pytest.raises(LLMError):
        build_provider("nope", "k", "")
