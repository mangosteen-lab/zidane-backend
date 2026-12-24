from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlsplit

from fastapi.testclient import TestClient
from pymongo import MongoClient
from redis import Redis

from app import main
from app.main import ControlPlane
from app.storage import MongoStore
from tests.conftest import TEST_DATABASE

# The smallest real PNG there is, for the routes that will only take a real image.
PNG_PIXEL = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
)


class FakeWebSocket:
    def __init__(self) -> None:
        self.messages: asyncio.Queue[dict] = asyncio.Queue()

    async def send_json(self, message: dict) -> None:
        await self.messages.put(message)

    async def close(self, **_kwargs) -> None:
        return None


def agent_receive(ws):
    """Next agent frame, answering heartbeats on the way.

    PING is on a timer, so it can land between any two frames; a test that asserts on
    frame order has to step over it rather than depend on how long it ran for. It has
    to answer as a real agent would, or the server closes on the pong deadline.
    """
    while True:
        message = ws.receive_json()
        if message.get("type") != "PING":
            return message
        ws.send_json({"type": "PONG", "ping_sent_at": message.get("sent_at")})


def agent_receive_type(ws, expected: str, limit: int = 8):
    """Next frame of a given type. Housekeeping can interleave with what a test wants."""
    seen = []
    for _ in range(limit):
        message = agent_receive(ws)
        if message.get("type") == expected:
            return message
        seen.append(message.get("type"))
    raise AssertionError(f"no {expected} frame; saw {seen}")


async def assert_cross_replica_routing() -> None:
    persistence = MongoStore()
    await persistence.start()
    first = ControlPlane(persistence)
    second = ControlPlane(persistence)
    await first.start()
    await second.start()
    socket = FakeWebSocket()
    try:
        await second.register("remote-agent", socket, time.time())
        await asyncio.sleep(0.1)
        assert await first.send("remote-agent", "TEST_COMMAND", value=42)
        command = await asyncio.wait_for(socket.messages.get(), 2)
        assert command["type"] == "TEST_COMMAND"
        assert command["value"] == 42

        request = asyncio.create_task(
            first.request("remote-agent", "MEMORY_QUERY", query="routing")
        )
        routed_request = await asyncio.wait_for(socket.messages.get(), 2)
        assert routed_request["reply_server"] == first.server_id
        await second.resolve_or_forward(
            "remote-agent",
            {
                "type": "MEMORY_RESULT",
                "request_id": routed_request["request_id"],
                "reply_server": routed_request["reply_server"],
                "ok": True,
                "items": [{"id": "routed"}],
            },
        )
        assert (await asyncio.wait_for(request, 2))["items"][0]["id"] == "routed"
    finally:
        await second.unregister("remote-agent", socket)  # type: ignore[arg-type]
        await first.stop()
        await second.stop()
        await persistence.close()


def test_mongo_persistence_and_agent_websocket(client) -> None:
    signup = client.post(
        "/api/v1/auth/signup",
        json={"email": " Owner@Example.Test ", "password": "correct-horse-battery"},
    )
    assert signup.status_code == 200
    assert signup.json()["user"] == {
        "user_id": signup.json()["user"]["user_id"],
        "email": "owner@example.test",
    }
    token = signup.json()["access_token"]
    headers = {"Authorization": f"Bearer {token}"}
    assert (
        client.post(
            "/api/v1/auth/login",
            json={
                "email": "OWNER@EXAMPLE.TEST",
                "password": "correct-horse-battery",
            },
        ).status_code
        == 200
    )
    second_signup = client.post(
        "/api/v1/auth/signup",
        json={"email": "second@example.test", "password": "second-password-123"},
    )
    assert second_signup.status_code == 200
    second_headers = {"Authorization": f"Bearer {second_signup.json()['access_token']}"}
    assert (
        client.get("/api/v1/users/me", headers=second_headers).json()["email"]
        == "second@example.test"
    )

    config = client.post(
        "/api/v1/config-maps",
        headers=headers,
        json={
            "name": "runtime",
            "title": "Runtime",
            "description": "Shared runtime settings.",
            "normal_values": {"LOG_LEVEL": "info"},
            "secret_values": {"MODEL_TOKEN": "never-return-this"},
        },
    )
    assert config.status_code == 201
    assert config.json()["title"] == "Runtime"
    assert config.json()["secret_values"] == [
        {"key": "MODEL_TOKEN", "configured": True}
    ]
    # The value is stored, but never handed back.
    assert "never-return-this" not in json.dumps(
        client.get("/api/v1/config-maps", headers=headers).json()
    )
    assert config.json()["visibility"] == "all"
    # A reserved name cannot be declared as a secret value.
    reserved = client.post(
        "/api/v1/config-maps",
        headers=headers,
        json={"name": "bad", "secret_values": {"ZIDANE_AGENT_API_KEY": "x"}},
    )
    assert reserved.status_code == 400
    assert (
        reserved.json()["detail"]["error"]["code"] == "config_map.reserved_secret_value"
    )
    key_response = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "test-agent"}
    )
    assert key_response.status_code == 201
    key = key_response.json()["api_key"]
    spare_key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "spare-agent"}
    ).json()
    listed_keys = client.get("/api/v1/agent-keys", headers=headers).json()["items"]
    assert {item["name"] for item in listed_keys} == {"test-agent", "spare-agent"}
    assert all("api_key" not in item for item in listed_keys)
    assert (
        client.delete(
            f"/api/v1/agent-keys/{spare_key['key_id']}", headers=headers
        ).status_code
        == 200
    )

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-1",
                "version": "1.0.0",
                "description": "test worker",
                "capacity": 2,
                "capabilities": {
                    "pi": True,
                    "agent_storage": {
                        "version": 3,
                        "resources": [
                            "skills",
                            "config_maps",
                            "llm_profiles",
                            "llm_profiles",
                        ],
                    },
                    "model_catalog": [
                        {
                            "id": "openai",
                            "name": "OpenAI",
                            "auth": [{"type": "api_key", "name": "OpenAI API key"}],
                            "configured": False,
                            "models": [{"id": "gpt-5", "name": "GPT-5"}],
                        },
                        {
                            "id": "openai-codex",
                            "name": "OpenAI Codex",
                            "auth": [
                                {
                                    "type": "oauth",
                                    "name": "ChatGPT subscription",
                                    "subscription": True,
                                }
                            ],
                            "configured": False,
                            "models": [{"id": "gpt-5", "name": "GPT-5"}],
                        },
                    ],
                },
            }
        )
        registered = agent_receive(ws)
        assert registered["type"] == "REGISTERED"
        agent_id = registered["agent_id"]
        first_session = registered["session_token"]

        with client.websocket_connect("/ws/agent") as second_ws:
            second_ws.send_json(
                {
                    "type": "REGISTER",
                    "api_key": key,
                    "name": "worker-2",
                    "version": "1.0.0",
                    "capacity": 1,
                }
            )
            agent_receive(second_ws)

        agents = client.get("/api/v1/agents", headers=headers).json()["items"]
        assert agents[0]["agent_id"] == agent_id
        assert agents[0]["capabilities"]["pi"] is True
        # The advertised catalog is the bulk of an agent document and is only read on
        # the agent's own page, so the fleet list — which a console polls — leaves it
        # out and the single agent carries it.
        assert "model_catalog" not in agents[0]["capabilities"]
        assert agents[0]["capabilities"]["agent_storage"]["version"] == 3
        one = client.get(f"/api/v1/agents/{agent_id}", headers=headers).json()
        assert len(one["capabilities"]["model_catalog"]) == 2

        ws.send_json(
            {
                "type": "PONG",
                "capacity_used": 1,
                "capacity": 2,
                "uptime_seconds": 12.5,
                "rss_bytes": 1024,
                "load_average": [0.1, 0.2, 0.3],
            }
        )
        ws.send_json(
            {
                "type": "LOG",
                "level": "info",
                "message": "agent is healthy",
                "fields": {"component": "test"},
            }
        )
        for _ in range(20):
            metrics = client.get(
                f"/api/v1/agents/{agent_id}/metrics", headers=headers
            ).json()
            logs = client.get(f"/api/v1/agents/{agent_id}/logs", headers=headers).json()
            if metrics["items"] and logs["items"]:
                break
            time.sleep(0.05)
        assert metrics["current"]["capacity_used"] == 1
        assert logs["items"][0]["message"] == "agent is healthy"

        changed = client.put(
            f"/api/v1/agents/{agent_id}",
            headers=headers,
            json={
                "name": "worker-primary",
                "description": "Managed worker",
                "capacity": 3,
            },
        )
        assert changed.status_code == 202
        assert changed.json()["name"] == "worker-primary"
        assert changed.json()["update_status"] == "pending"
        info_state = agent_receive(ws)
        assert info_state["type"] == "APPLY_AGENT_INFO"
        assert info_state["capacity"] == 3
        ws.send_json(
            {
                "type": "AGENT_INFO_APPLIED",
                "revision": info_state["revision"],
                "name": info_state["name"],
                "description": info_state["description"],
                "capacity": info_state["capacity"],
            }
        )
        for _ in range(20):
            managed_agent = client.get(
                f"/api/v1/agents/{agent_id}", headers=headers
            ).json()
            if (
                managed_agent.get("applied_agent_info_revision")
                == info_state["revision"]
            ):
                break
            time.sleep(0.05)
        assert managed_agent["description"] == "Managed worker"
        assert managed_agent["capacity"] == 3

        auth_started = client.post(
            f"/api/v1/agents/{agent_id}/llm-auth",
            headers=headers,
            json={
                "provider": "openai",
                "auth_method": "api_key",
                "secret_value": "MODEL_TOKEN",
            },
        )
        assert auth_started.status_code == 202
        auth_flow_id = auth_started.json()["flow_id"]
        auth_command = agent_receive(ws)
        assert auth_command["type"] == "LLM_AUTH_START"
        assert auth_command["flow_id"] == auth_flow_id
        assert auth_command["secret_value"] == "MODEL_TOKEN"
        assert "credential" not in auth_command
        overlapping_auth = client.post(
            f"/api/v1/agents/{agent_id}/llm-auth",
            headers=headers,
            json={
                "provider": "openai",
                "auth_method": "api_key",
                "secret_value": "MODEL_TOKEN",
            },
        )
        assert overlapping_auth.status_code == 409
        assert (
            overlapping_auth.json()["detail"]["error"]["code"] == "llm.auth_in_progress"
        )
        ws.send_json(
            {
                "type": "LLM_AUTH_DONE",
                "flow_id": auth_flow_id,
                "provider": "openai",
                "auth_method": "api_key",
                "configured": True,
                "source": "Pi credential store",
            }
        )
        for _ in range(20):
            auth_flow = client.get(
                f"/api/v1/agents/{agent_id}/llm-auth/{auth_flow_id}",
                headers=headers,
            ).json()
            if auth_flow["status"] == "succeeded":
                break
            time.sleep(0.05)
        assert auth_flow["configured"] is True
        assert "credential" not in auth_flow
        authenticated_agent = client.get(
            f"/api/v1/agents/{agent_id}", headers=headers
        ).json()
        openai_capability = next(
            item
            for item in authenticated_agent["capabilities"]["model_catalog"]
            if item["id"] == "openai"
        )
        assert openai_capability["configured"] is True
        assert openai_capability["configured_auth_type"] == "api_key"

        oauth_started = client.post(
            f"/api/v1/agents/{agent_id}/llm-auth",
            headers=headers,
            json={"provider": "openai-codex", "auth_method": "oauth"},
        )
        assert oauth_started.status_code == 202
        oauth_flow_id = oauth_started.json()["flow_id"]
        assert agent_receive(ws)["type"] == "LLM_AUTH_START"
        ws.send_json(
            {
                "type": "LLM_AUTH_PROMPT",
                "flow_id": oauth_flow_id,
                "prompt_id": "login-method",
                "prompt": {
                    "type": "select",
                    "message": "Choose login method",
                    "options": [
                        {"id": "browser", "label": "Browser"},
                        {"id": "device_code", "label": "Device code"},
                    ],
                },
            }
        )
        for _ in range(20):
            oauth_flow = client.get(
                f"/api/v1/agents/{agent_id}/llm-auth/{oauth_flow_id}",
                headers=headers,
            ).json()
            if oauth_flow["status"] == "waiting_input":
                break
            time.sleep(0.05)
        answered = client.post(
            f"/api/v1/agents/{agent_id}/llm-auth/{oauth_flow_id}/input",
            headers=headers,
            json={"prompt_id": "login-method", "value": "device_code"},
        )
        assert answered.status_code == 202
        auth_input = agent_receive(ws)
        assert auth_input["type"] == "LLM_AUTH_INPUT"
        assert auth_input["value"] == "device_code"
        ws.send_json(
            {
                "type": "LLM_AUTH_EVENT",
                "flow_id": oauth_flow_id,
                "event": {
                    "type": "device_code",
                    "user_code": "ABCD-EFGH",
                    "verification_uri": "https://auth.example.test/device",
                    "expires_in_seconds": 900,
                },
            }
        )
        for _ in range(20):
            oauth_flow = client.get(
                f"/api/v1/agents/{agent_id}/llm-auth/{oauth_flow_id}",
                headers=headers,
            ).json()
            if oauth_flow["status"] == "waiting_user":
                break
            time.sleep(0.05)
        assert oauth_flow["event"]["user_code"] == "ABCD-EFGH"

        # LLM profiles are agent-owned: these routes are relays, and the control
        # plane keeps no copy and never sees a credential.
        with ThreadPoolExecutor(max_workers=1) as executor:
            creating = executor.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/llm-profiles",
                headers=headers,
                json={
                    "name": "OpenAI primary",
                    "provider": "openai",
                    "model": "gpt-5",
                    "secret_value": "MODEL_TOKEN",
                    "thinking_level": "high",
                },
            )
            create_request = agent_receive(ws)
            assert create_request["type"] == "AGENT_DATA"
            assert create_request["operation"] == "llm.create"
            # The credential is named, never carried.
            assert create_request["secret_value"] == "MODEL_TOKEN"
            assert "credential" not in create_request
            assert "never-return-this" not in json.dumps(create_request)
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": create_request["request_id"],
                    "ok": True,
                    "result": {
                        "item": {
                            "profile_id": "profile-1",
                            "name": create_request["name"],
                            "provider": "openai",
                            "model": "gpt-5",
                            "secret_value": "MODEL_TOKEN",
                            "is_default": True,
                        }
                    },
                }
            )
            created = creating.result(timeout=2)
            assert created.status_code == 201
            assert created.json()["profile_id"] == "profile-1"
            assert created.json()["is_default"] is True

            selecting = executor.submit(
                client.put,
                f"/api/v1/agents/{agent_id}/llm-profile/profile-1",
                headers=headers,
            )
            select_request = agent_receive(ws)
            assert select_request["operation"] == "llm.select"
            assert select_request["profile_id"] == "profile-1"
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": select_request["request_id"],
                    "ok": True,
                    "result": {"item": {"profile_id": "profile-1", "is_default": True}},
                }
            )
            assert selecting.result(timeout=2).status_code == 200

            # A rejection from the agent surfaces rather than being invented here.
            refusing = executor.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/llm-profiles",
                headers=headers,
                json={
                    "name": "Bad",
                    "provider": "openai",
                    "model": "gpt-5",
                    "secret_value": "ABSENT_KEY",
                },
            )
            refuse_request = agent_receive(ws)
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": refuse_request["request_id"],
                    "ok": False,
                    "error": "no config map declares ABSENT_KEY",
                }
            )
            refused = refusing.result(timeout=2)
            assert refused.status_code == 400
            assert refused.json()["detail"]["error"]["code"] == "agent.storage_rejected"

        # Nothing about the profile is persisted server-side.
        assert (
            "llm_profiles"
            not in MongoClient(os.environ["ZIDANE_MONGO_URI"])[
                TEST_DATABASE
            ].list_collection_names()
        )

        prompted = client.post(
            f"/api/v1/agents/{agent_id}/prompts",
            headers=headers,
            json={"text": "say hello"},
        )
        assert prompted.status_code == 202
        prompt_message = agent_receive(ws)
        assert prompt_message["type"] == "PROMPT"
        # The agent resolves its own profile; the frame carries at most an id.
        assert prompt_message["profile_id"] == ""
        assert "profile" not in prompt_message

        # The prompt is stored alongside the reply, so a reopened console can rebuild
        # the whole conversation rather than only the agent's half of it.
        delivery_id = prompted.json()["delivery_id"]
        ws.send_json(
            {
                "type": "PROMPT_EVENT",
                "delivery_id": delivery_id,
                "event": "text",
                "text": "# Hello\n",
            }
        )
        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": delivery_id,
                "status": "completed",
                "final_text": "# Hello\n",
            }
        )
        for _ in range(40):
            transcript = client.get(
                f"/api/v1/agents/{agent_id}/events?delivery_id={delivery_id}",
                headers=headers,
            ).json()["items"]
            if len(transcript) == 3:
                break
            time.sleep(0.05)
        assert [item["type"] for item in transcript] == [
            "PROMPT_SENT",
            "PROMPT_EVENT",
            "PROMPT_DONE",
        ]
        assert transcript[0]["text"] == "say hello"
        assert transcript[0]["conversation_id"] == prompted.json()["conversation_id"]
        assert (
            len(
                client.get(
                    f"/api/v1/agents/{agent_id}/events?limit=1", headers=headers
                ).json()["items"]
            )
            == 1
        )
        # A conversation can ask for its own events alone: the feed holds every
        # conversation the agent has had, and a console watching one reply arrive
        # should not be handed the rest.
        conversation_id = prompted.json()["conversation_id"]
        mine = client.get(
            f"/api/v1/agents/{agent_id}/events?conversation_id={conversation_id}",
            headers=headers,
        ).json()["items"]
        assert mine and all(item["conversation_id"] == conversation_id for item in mine)
        assert not client.get(
            f"/api/v1/agents/{agent_id}/events?conversation_id=nobody",
            headers=headers,
        ).json()["items"]

        # Direct chat continues one Pi conversation, so the agent keeps its session and
        # workspace between messages instead of starting over on every prompt.
        again = client.post(
            f"/api/v1/agents/{agent_id}/prompts",
            headers=headers,
            json={"text": "and again"},
        )
        assert again.status_code == 202
        assert again.json()["conversation_id"] == prompted.json()["conversation_id"]
        assert (
            agent_receive(ws)["conversation_id"] == prompted.json()["conversation_id"]
        )
        # Direct messages are one flat stream, keyed by the agent itself.
        assert prompted.json()["thread_id"] is None
        assert prompted.json()["conversation_id"] == agent_id
        stream = client.get(
            f"/api/v1/agents/{agent_id}/messages", headers=headers
        ).json()
        assert [item["text"] for item in stream["items"]] == ["say hello", "and again"]
        assert all(item["thread"] is None for item in stream["items"])

        # A thread hangs off one message, and is its own Pi session.
        parent = stream["items"][0]
        opened = client.post(
            f"/api/v1/messages/{parent['message_id']}/threads", headers=headers
        )
        assert opened.status_code == 201
        assert opened.json()["parent_message_id"] == parent["message_id"]
        assert opened.json()["title"] == "say hello"
        # Opening it again is the same thread, not a second one.
        assert (
            client.post(
                f"/api/v1/messages/{parent['message_id']}/threads", headers=headers
            ).json()["thread_id"]
            == opened.json()["thread_id"]
        )

        in_thread = client.post(
            f"/api/v1/agents/{agent_id}/prompts",
            headers=headers,
            json={"text": "in the thread", "thread_id": opened.json()["thread_id"]},
        )
        assert in_thread.json()["conversation_id"] == opened.json()["thread_id"]
        assert agent_receive(ws)["conversation_id"] == opened.json()["thread_id"]

        # A reply stays in the thread; the main stream only gains a reply count.
        thread_view = client.get(
            f"/api/v1/threads/{opened.json()['thread_id']}/messages", headers=headers
        ).json()
        assert thread_view["parent"]["text"] == "say hello"
        assert [item["text"] for item in thread_view["items"]] == ["in the thread"]
        refreshed = client.get(
            f"/api/v1/agents/{agent_id}/messages", headers=headers
        ).json()
        assert refreshed["items"][0]["thread"]["reply_count"] == 1

        # Knowledge is an account resource now, not a per-agent connector.
        article = client.post(
            "/api/v1/knowledge",
            headers=headers,
            json={
                "name": "How To Articles",
                "description": "A collection of how-to guides.",
                "tags": ["How-To"],
                "content": "Everything below is a guide.",
            },
        )
        assert article.status_code == 201
        child = client.post(
            "/api/v1/knowledge",
            headers=headers,
            json={
                "name": "How To Configure NFS Server on CentOS 7",
                "content": "### Server\n\nInstall nfs-utils.",
                "parent_id": article.json()["knowledge_id"],
            },
        )
        assert child.json()["parent_id"] == article.json()["knowledge_id"]
        # An article cannot be filed under its own descendant.
        assert (
            client.put(
                f"/api/v1/knowledge/{article.json()['knowledge_id']}",
                headers=headers,
                json={"name": "Loop", "parent_id": child.json()["knowledge_id"]},
            ).json()["detail"]["error"]["code"]
            == "knowledge.cycle"
        )
        # Images live with the article and never appear in a listing.
        assert (
            client.put(
                f"/api/v1/knowledge/{child.json()['knowledge_id']}/assets/image.png",
                headers=headers,
                json={"name": "image.png", "data": base64.b64encode(b"png").decode()},
            ).status_code
            == 200
        )
        listed = client.get("/api/v1/knowledge", headers=headers).json()["items"]
        assert {item["name"] for item in listed} == {
            "How To Articles",
            "How To Configure NFS Server on CentOS 7",
        }
        assert all(item["content"] == "" for item in listed)
        fetched = client.get(
            f"/api/v1/knowledge/{child.json()['knowledge_id']}", headers=headers
        ).json()
        assert fetched["assets"] == ["image.png"]
        assert "Install nfs-utils" in fetched["content"]

        exported = client.post(f"/api/v1/agents/{agent_id}/export", headers=headers)
        assert exported.status_code == 202
        export_command = agent_receive(ws)
        assert export_command["type"] == "EXPORT"
        upload = urlsplit(export_command["upload_url"])
        archive_bytes = b"portable-agent-archive"
        assert (
            client.put(
                f"{upload.path}?{upload.query}",
                content=archive_bytes,
                headers={"content-type": "application/gzip"},
            ).status_code
            == 204
        )
        downloaded = client.get(
            f"/api/v1/agents/{agent_id}/exports/{exported.json()['export_id']}",
            headers=headers,
        )
        assert downloaded.content == archive_bytes

        imported = client.post(
            f"/api/v1/agents/{agent_id}/imports",
            headers=headers,
            json={
                "archive_base64": base64.b64encode(archive_bytes).decode(),
                "mode": "validate",
            },
        )
        assert imported.status_code == 202
        import_command = agent_receive(ws)
        assert import_command["type"] == "IMPORT"
        archive_download = urlsplit(import_command["download_url"])
        assert (
            client.get(f"{archive_download.path}?{archive_download.query}").content
            == archive_bytes
        )
        ws.send_json(
            {
                "type": "IMPORT_DONE",
                "import_id": imported.json()["import_id"],
                "status": "validated",
            }
        )

        with ThreadPoolExecutor(max_workers=1) as executor:
            storing = executor.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/memories",
                headers=headers,
                json={
                    "text": "Production changes require peer review.",
                    "tags": ["deployments"],
                    "sensitivity": "private",
                    "ttl_days": 90,
                },
            )
            memory_request = agent_receive(ws)
            assert memory_request["type"] == "MEMORY_STORE"
            memory_id = "memory-1"
            ws.send_json(
                {
                    "type": "MEMORY_RESULT",
                    "request_id": memory_request["request_id"],
                    "ok": True,
                    "memory": {
                        "id": memory_id,
                        "text": memory_request["text"],
                        "tags": memory_request["tags"],
                        "sensitivity": memory_request["sensitivity"],
                    },
                }
            )
            assert storing.result(timeout=2).status_code == 201

            querying = executor.submit(
                client.get,
                f"/api/v1/agents/{agent_id}/memories?query=production",
                headers=headers,
            )
            memory_query = agent_receive(ws)
            assert memory_query["type"] == "MEMORY_QUERY"
            ws.send_json(
                {
                    "type": "MEMORY_RESULT",
                    "request_id": memory_query["request_id"],
                    "ok": True,
                    "items": [
                        {
                            "id": memory_id,
                            "text": "Production changes require peer review.",
                        }
                    ],
                }
            )
            assert querying.result(timeout=2).json()["items"][0]["id"] == memory_id

            deleting = executor.submit(
                client.delete,
                f"/api/v1/agents/{agent_id}/memories/{memory_id}",
                headers=headers,
            )
            memory_delete = agent_receive(ws)
            assert memory_delete["type"] == "MEMORY_DELETE"
            ws.send_json(
                {
                    "type": "MEMORY_RESULT",
                    "request_id": memory_delete["request_id"],
                    "ok": True,
                }
            )
            assert deleting.result(timeout=2).json() == {"deleted": True}

            listing_skills = executor.submit(
                client.get,
                f"/api/v1/agents/{agent_id}/skills",
                headers=headers,
            )
            skill_list_request = agent_receive(ws)
            assert skill_list_request["type"] == "AGENT_DATA"
            assert skill_list_request["operation"] == "skill.list"
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": skill_list_request["request_id"],
                    "ok": True,
                    "result": {"items": []},
                }
            )
            assert listing_skills.result(timeout=2).json() == {"items": []}

            creating_skill = executor.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/skills",
                headers=headers,
                json={
                    "name": "Deployment checks",
                    "content": "---\nname: deployment-checks\ndescription: Verify deployments\n---\n",
                },
            )
            skill_create_request = agent_receive(ws)
            assert skill_create_request["operation"] == "skill.create"
            assert skill_create_request["name"] == "Deployment checks"
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": skill_create_request["request_id"],
                    "ok": True,
                    "result": {
                        "item": {
                            "skill_id": "skill-1",
                            "name": skill_create_request["name"],
                            "content": skill_create_request["content"],
                        }
                    },
                }
            )
            assert creating_skill.result(timeout=2).status_code == 201

            getting_skill = executor.submit(
                client.get,
                f"/api/v1/agents/{agent_id}/skills/skill-1",
                headers=headers,
            )
            skill_get_request = agent_receive(ws)
            assert skill_get_request["operation"] == "skill.get"
            assert skill_get_request["skill_id"] == "skill-1"
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": skill_get_request["request_id"],
                    "ok": True,
                    "result": {
                        "item": {
                            "skill_id": "skill-1",
                            "name": "Deployment checks",
                            "content": "# Deployment checks",
                        }
                    },
                }
            )
            assert getting_skill.result(timeout=2).json()["content"] == (
                "# Deployment checks"
            )

            getting_config = executor.submit(
                client.get,
                f"/api/v1/agents/{agent_id}/config-maps/local-config-1",
                headers=headers,
            )
            config_get_request = agent_receive(ws)
            assert config_get_request["operation"] == "config.get"
            assert config_get_request["config_id"] == "local-config-1"
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": config_get_request["request_id"],
                    "ok": True,
                    "result": {
                        "item": {
                            "config_id": "local-config-1",
                            "name": "runtime",
                            "values": {"LOG_LEVEL": "info"},
                            "source": {
                                "scope": "account",
                                "id": config.json()["config_map_id"],
                            },
                        }
                    },
                }
            )
            assert getting_config.result(timeout=2).json()["values"] == {
                "LOG_LEVEL": "info"
            }

        with client.websocket_connect("/ws/agent") as ws2:
            ws2.send_json(
                {
                    "type": "REGISTER",
                    "api_key": key,
                    "name": "worker-2",
                    "version": "1.0.0",
                    "capacity": 1,
                }
            )
            agent2_id = ws2.receive_json()["agent_id"]
            room_id = next(
                room["room_id"]
                for room in client.get("/api/v1/rooms", headers=headers).json()["items"]
                if room["is_default"]
            )
            group = client.post(
                f"/api/v1/rooms/{room_id}/messages",
                headers=headers,
                json={"text": "@all review the deployment plan"},
            )
            assert set(group.json()["deliveries"]) == {agent_id, agent2_id}
            first_prompt = agent_receive(ws)
            second_prompt = ws2.receive_json()
            ws.send_json(
                {
                    "type": "PROMPT_DONE",
                    "delivery_id": first_prompt["delivery_id"],
                    "conversation_id": room_id,
                    "status": "completed",
                    "final_text": "@worker-2 please verify the rollback step.",
                }
            )
            relayed = ws2.receive_json()
            assert relayed["type"] == "PROMPT"
            assert relayed["group_chat"]["hop"] == 1
            ws2.send_json(
                {
                    "type": "PROMPT_DONE",
                    "delivery_id": second_prompt["delivery_id"],
                    "conversation_id": room_id,
                    "status": "completed",
                    "final_text": "The deployment checks look good.",
                }
            )
            ws2.send_json(
                {
                    "type": "PROMPT_DONE",
                    "delivery_id": relayed["delivery_id"],
                    "conversation_id": room_id,
                    "status": "completed",
                    "final_text": "Rollback verification is complete.",
                }
            )
            for _ in range(20):
                room_messages = client.get(
                    f"/api/v1/rooms/{room_id}/messages", headers=headers
                ).json()["items"]
                if len(room_messages) == 4:
                    break
                time.sleep(0.05)
            assert [message["author_type"] for message in room_messages] == [
                "user",
                "agent",
                "agent",
                "agent",
            ]
            assert room_messages[-1]["text"] == "Rollback verification is complete."

        synced = client.post(
            f"/api/v1/agents/{agent_id}/sync",
            headers=headers,
            json={
                "config_map_ids": [config.json()["config_map_id"]],
            },
        )
        assert synced.status_code == 202
        applied = agent_receive(ws)
        assert applied["type"] == "APPLY_STATE"
        assert applied["config"] == {"LOG_LEVEL": "info"}
        # Values are not stored on this side, so a push carries none.
        assert applied["secrets"] == {"MODEL_TOKEN": "never-return-this"}

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "session_token": first_session,
                "name": "worker-1",
                "version": "1.0.0",
                "capacity": 2,
            }
        )
        reconnected = agent_receive(ws)
        assert reconnected["type"] == "REGISTERED"
        assert reconnected["agent_id"] == agent_id
        assert reconnected["session_token"] != first_session
        rotated_session = reconnected["session_token"]

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "session_token": first_session,
                "name": "worker-1",
            }
        )
        rejected = agent_receive(ws)
        assert rejected["code"] == "auth.invalid_session"

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "session_token": rotated_session,
                "name": "worker-1",
                "version": "1.0.0",
                "capacity": 2,
            }
        )
        assert agent_receive(ws)["type"] == "REGISTERED"

    assert client.get("/api/v1/agents", headers=second_headers).json()["items"] == []
    assert (
        client.get(f"/api/v1/agents/{agent_id}", headers=second_headers).status_code
        == 404
    )
    assert (
        client.put(
            f"/api/v1/agents/{agent_id}",
            headers=second_headers,
            json={"name": "forbidden", "description": "", "capacity": 1},
        ).status_code
        == 404
    )
    assert (
        client.get(
            f"/api/v1/agents/{agent_id}/llm-profiles",
            headers=second_headers,
        ).status_code
        == 404
    )
    assert (
        client.get(
            f"/api/v1/agents/{agent_id}/knowledge-sources",
            headers=second_headers,
        ).status_code
        == 404
    )

    second_refresh = second_signup.json()["refresh_token"]
    refreshed = client.post(
        "/api/v1/auth/refresh", json={"refresh_token": second_refresh}
    )
    assert refreshed.status_code == 200
    assert (
        client.post(
            "/api/v1/auth/refresh", json={"refresh_token": second_refresh}
        ).status_code
        == 401
    )
    rotated = refreshed.json()
    assert (
        client.post(
            "/api/v1/auth/logout",
            headers={"Authorization": f"Bearer {rotated['access_token']}"},
        ).status_code
        == 200
    )
    assert (
        client.post(
            "/api/v1/auth/refresh",
            json={"refresh_token": rotated["refresh_token"]},
        ).status_code
        == 401
    )

    asyncio.run(assert_cross_replica_routing())

    database = MongoClient(os.environ["ZIDANE_MONGO_URI"])[TEST_DATABASE]
    assert database.users.count_documents({}) == 2
    assert database.rooms.count_documents({"is_default": True}) == 2
    assert database.tokens.find_one({"_id": token}) is None
    assert database.tokens.find_one({"_id": hashlib.sha256(token.encode()).hexdigest()})
    assert database.agents.find_one({"_id": agent_id})["name"] == "worker-primary"
    assert database.agent_sessions.count_documents({"agent_id": agent_id}) == 1
    stored_map = database.config_maps.find_one({"name": "runtime"})
    assert sorted(stored_map["secret_values"]) == ["MODEL_TOKEN"]
    assert "never-return-this" not in json.dumps(stored_map["secret_values"])
    # There is no separate secret collection any more.
    assert "secrets" not in database.list_collection_names()


def register_storage_agent(client: TestClient, headers: dict[str, str], name: str):
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": f"{name}-key"}
    ).json()["api_key"]
    ws = client.websocket_connect("/ws/agent").__enter__()
    ws.send_json(
        {
            "type": "REGISTER",
            "api_key": key,
            "name": name,
            "version": "1.0.0",
            "capacity": 1,
            "capabilities": {
                "agent_storage": {
                    "version": 2,
                    "resources": ["skills", "config_maps", "secrets"],
                }
            },
        }
    )
    return ws, agent_receive(ws)["agent_id"]


def test_account_resources_are_only_shared_with_permitted_agents(client) -> None:
    signup = client.post(
        "/api/v1/auth/signup",
        json={"email": "acl@example.test", "password": "correct-horse-battery"},
    )
    headers = {"Authorization": f"Bearer {signup.json()['access_token']}"}
    granted_ws, granted_id = register_storage_agent(client, headers, "granted")
    denied_ws, denied_id = register_storage_agent(client, headers, "denied")
    try:
        config = client.post(
            "/api/v1/config-maps",
            headers=headers,
            json={
                "name": "restricted-runtime",
                "normal_values": {"LOG_LEVEL": "debug"},
                "visibility": "selected",
                "agent_ids": [granted_id],
            },
        )
        assert config.status_code == 201
        assert config.json()["agent_ids"] == [granted_id]
        skill = client.post(
            "/api/v1/skills",
            headers=headers,
            json={
                "name": "Restricted runbook",
                "content": "# Restricted runbook\n",
                "visibility": "selected",
                "agent_ids": [granted_id],
            },
        )
        assert skill.status_code == 201
        # A skill is stamped with its own id, so every copy of the file — on an agent, in
        # a branch, pasted anywhere — still says which skill it is.
        stamped = f"---\nid: {skill.json()['skill_id']}\n---\n# Restricted runbook\n"
        assert skill.json()["content"] == stamped
        assert skill.json()["size_bytes"] == len(stamped.encode())
        listed_skills = client.get("/api/v1/skills", headers=headers).json()["items"]
        assert listed_skills[0]["visibility"] == "selected"
        assert "content" not in listed_skills[0]
        assert (
            client.get(
                f"/api/v1/skills/{skill.json()['skill_id']}", headers=headers
            ).json()["content"]
            == stamped
        )
        duplicate = client.post(
            "/api/v1/skills",
            headers=headers,
            json={"name": "Restricted runbook", "content": "# Another\n"},
        )
        assert duplicate.status_code == 409
        assert duplicate.json()["detail"]["error"]["code"] == "skill.duplicate_name"

        refused_sync = client.post(
            f"/api/v1/agents/{denied_id}/sync",
            headers=headers,
            json={"config_map_ids": [config.json()["config_map_id"]]},
        )
        assert refused_sync.status_code == 403
        # A permitted agent is sent the current values, in one refresh command.
        with ThreadPoolExecutor(max_workers=1) as executor:
            resync = executor.submit(
                client.post,
                f"/api/v1/agents/{granted_id}/account-sync",
                headers=headers,
            )
            command = agent_receive(granted_ws)
            assert command["operation"] == "account.refresh"
            # The agent's copy carries the account row's id, so the two levels agree on
            # which skill it is without keeping a mapping on either side.
            assert command["skills"][0]["source_id"] == skill.json()["skill_id"]
            assert command["skills"][0]["content"] == stamped
            assert command["configs"][0]["normal_values"] == {"LOG_LEVEL": "debug"}
            assert command["configs"][0]["secret_entries"] == {}
            granted_ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": command["request_id"],
                    "ok": True,
                    "result": {
                        "skills": {"updated": 1},
                        "configs": {"updated": 1},
                    },
                }
            )
            assert resync.result(timeout=2).status_code == 200

            # Revoking visibility leaves nothing for the agent to refresh from.
            assert (
                client.put(
                    f"/api/v1/config-maps/{config.json()['config_map_id']}",
                    headers=headers,
                    json={
                        "name": "restricted-runtime",
                        "normal_values": {"LOG_LEVEL": "debug"},
                        "visibility": "none",
                    },
                ).status_code
                == 200
            )
            revoked = executor.submit(
                client.post,
                f"/api/v1/agents/{granted_id}/account-sync",
                headers=headers,
            )
            revoked_command = agent_receive(granted_ws)
            assert len(revoked_command["skills"]) == 1
            assert revoked_command["configs"] == []
            granted_ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": revoked_command["request_id"],
                    "ok": True,
                    "result": {"configs": {"removed": 1}},
                }
            )
            assert revoked.result(timeout=2).status_code == 200
    finally:
        granted_ws.__exit__(None, None, None)
        denied_ws.__exit__(None, None, None)


def test_account_resources_round_trip_through_a_git_repository(
    client, monkeypatch
) -> None:
    """Export commits every skill to a branch; import pulls that branch back in."""
    import httpx

    from app import skill_repository

    # A GitHub stand-in: enough of the Git Data and contents APIs to round-trip.
    committed: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/repos/acme/skills":
            return httpx.Response(200, json={"default_branch": "main"})
        if path == "/repos/acme/skills/branches":
            return httpx.Response(200, json=[{"name": "main"}, {"name": "shared"}])
        if path == "/repos/acme/skills/git/ref/heads/main":
            return httpx.Response(200, json={"object": {"sha": "base-sha"}})
        if path == "/repos/acme/skills/git/commits/base-sha":
            return httpx.Response(200, json={"tree": {"sha": "base-tree"}})
        if path == "/repos/acme/skills/git/trees" and request.method == "POST":
            body = json.loads(request.content)
            assert body["base_tree"] == "base-tree"
            for entry in body["tree"]:
                committed[entry["path"]] = entry["content"]
            return httpx.Response(201, json={"sha": "new-tree"})
        if path == "/repos/acme/skills/git/commits" and request.method == "POST":
            return httpx.Response(201, json={"sha": "new-commit"})
        if path.startswith("/repos/acme/skills/git/ref/heads/"):
            return httpx.Response(404, json={})
        if path == "/repos/acme/skills/git/refs" and request.method == "POST":
            return httpx.Response(201, json={})
        if path.startswith("/repos/acme/skills/contents/"):
            wanted = path[len("/repos/acme/skills/contents/") :]
            if wanted in committed:
                return httpx.Response(
                    200,
                    json={
                        "encoding": "base64",
                        "content": base64.b64encode(
                            committed[wanted].encode()
                        ).decode(),
                    },
                )
            # A directory listing: whatever sits directly under this path.
            names = [
                name.split("/")[-1]
                for name in committed
                if name.startswith(f"{wanted}/")
                and name.count("/") == wanted.count("/") + 1
            ]
            if not names:
                return httpx.Response(404, json={})
            return httpx.Response(
                200, json=[{"name": name, "type": "file"} for name in names]
            )
        return httpx.Response(404, json={})

    async def fake_open(self):
        return httpx.AsyncClient(transport=httpx.MockTransport(handler))

    monkeypatch.setattr(skill_repository.SkillRepository, "_open", fake_open)

    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "gitskills@example.test", "password": "git-password-123"},
        ).json()["access_token"]
    }
    skill_id = client.post(
        "/api/v1/skills",
        headers=headers,
        json={
            "name": "deploy-checks",
            "content": "---\nname: deploy-checks\n---\n# Deploy checks\n",
            "visibility": "all",
        },
    ).json()["skill_id"]
    client.post(
        "/api/v1/config-maps",
        headers=headers,
        json={
            "name": "runtime",
            "title": "Runtime",
            "normal_values": {"LOG_LEVEL": "info"},
            "secret_values": {"MODEL_TOKEN": "atl-secret"},
        },
    )
    # A token is required the first time, and is never handed back.
    assert (
        client.put(
            "/api/v1/skill-repository",
            headers=headers,
            json={"url": "https://github.com/acme/skills"},
        ).status_code
        == 400
    )
    configured = client.put(
        "/api/v1/skill-repository",
        headers=headers,
        json={"url": "https://github.com/acme/skills.git", "token": "ghp-secret-token"},
    )
    assert configured.status_code == 200
    assert configured.json()["provider"] == "github"
    assert configured.json()["token_configured"] is True
    assert (
        "ghp-secret-token"
        not in client.get("/api/v1/skill-repository", headers=headers).text
    )

    listed = client.get("/api/v1/skill-repository/branches", headers=headers)
    assert listed.json() == {"default_branch": "main", "branches": ["main", "shared"]}

    pushed = client.post(
        "/api/v1/account/export", headers=headers, json={"branch": "skills/from-zidane"}
    )
    assert pushed.status_code == 200
    assert pushed.json() == {
        "skills": 1,
        "config_maps": 1,
        "knowledge": 0,
        "branch": "skills/from-zidane",
        "base": "main",
        "files": ["config-maps/runtime.json", "skills/deploy-checks.md"],
    }
    # The file carries the account row's id, which is what lets a pull find the same
    # skill again after it has been renamed on the branch.
    assert (
        committed["skills/deploy-checks.md"]
        == f"---\nid: {skill_id}\nname: deploy-checks\n---\n# Deploy checks\n"
    )
    exported_map = json.loads(committed["config-maps/runtime.json"])
    assert exported_map["title"] == "Runtime"
    assert exported_map["normal_values"] == {"LOG_LEVEL": "info"}
    # Names travel; the value stays in the account.
    assert exported_map["secret_values"] == ["MODEL_TOKEN"]
    assert "atl-secret" not in json.dumps(exported_map)

    # A branch name that would escape its path is refused before any request is made.
    assert (
        client.post(
            "/api/v1/account/export", headers=headers, json={"branch": "../evil"}
        ).json()["detail"]["error"]["code"]
        == "repository.invalid_branch"
    )

    # Pulling the branch back updates both kinds in place rather than duplicating them.
    pulled = client.post(
        "/api/v1/account/import", headers=headers, json={"branch": "skills/from-zidane"}
    )
    assert pulled.status_code == 200
    assert pulled.json()["counts"] == {
        "skills": {"created": 0, "updated": 1},
        "config_maps": {"created": 0, "updated": 1},
        "knowledge": {"created": 0, "updated": 0},
    }
    assert len(client.get("/api/v1/skills", headers=headers).json()["items"]) == 1
    # The value the repository could not carry is still the one held here.
    restored = client.get("/api/v1/config-maps", headers=headers).json()["items"][0]
    assert restored["secret_values"] == [{"key": "MODEL_TOKEN", "configured": True}]

    # Anything new on the branch is created, with its secret names declared but unset.
    committed["skills/incident.md"] = "---\nname: incident\n---\n# Incident\n"
    committed["config-maps/jira.json"] = json.dumps(
        {
            "title": "Jira",
            "normal_values": {"JIRA_URL": "https://x"},
            "secret_values": ["JIRA_TOKEN"],
        }
    )
    again = client.post(
        "/api/v1/account/import", headers=headers, json={"branch": "skills/from-zidane"}
    ).json()
    assert again["counts"]["skills"]["created"] == 1
    assert again["counts"]["config_maps"]["created"] == 1
    jira = [item for item in again["items"] if item["name"] == "jira"][0]
    assert jira["unset_secrets"] == ["JIRA_TOKEN"]
    # The skill's own frontmatter names it, not the file.
    assert "incident" in [
        item["name"]
        for item in client.get("/api/v1/skills", headers=headers).json()["items"]
    ]

    # Renaming a skill on the branch renames the one here. The id in the frontmatter is
    # what says they are the same skill; matching on the name would have made a second
    # copy and left the account holding both.
    del committed["skills/deploy-checks.md"]
    committed["skills/release-checks.md"] = (
        f"---\nid: {skill_id}\nname: release-checks\n---\n# Release checks\n"
    )
    renamed = client.post(
        "/api/v1/account/import", headers=headers, json={"branch": "skills/from-zidane"}
    ).json()
    assert renamed["counts"]["skills"] == {"created": 0, "updated": 2}
    named = {
        item["name"]: item["skill_id"]
        for item in client.get("/api/v1/skills", headers=headers).json()["items"]
    }
    assert "deploy-checks" not in named
    assert named["release-checks"] == skill_id

    # A file with no id of its own still matches by name, and is given one on the way in.
    committed["skills/incident.md"] = "---\nname: incident\n---\n# Incident v2\n"
    client.post(
        "/api/v1/account/import", headers=headers, json={"branch": "skills/from-zidane"}
    )
    incident = client.get(f"/api/v1/skills/{named['incident']}", headers=headers).json()
    assert incident["content"] == (
        f"---\nid: {named['incident']}\nname: incident\n---\n# Incident v2\n"
    )

    # A branch that would merge two skills into one is reported, not applied.
    committed["skills/release-checks.md"] = (
        f"---\nid: {skill_id}\nname: incident\n---\n# Clashing\n"
    )
    clashing = client.post(
        "/api/v1/account/import", headers=headers, json={"branch": "skills/from-zidane"}
    ).json()
    assert [item for item in clashing["items"] if item["outcome"] == "conflict"]
    assert (
        client.get(f"/api/v1/skills/{skill_id}", headers=headers).json()["name"]
        == "release-checks"
    )


def test_gitlab_uses_its_own_api_paths(client, monkeypatch) -> None:
    """GitLab hangs branches off `/repository/`; GitHub does not. Cover both shapes."""
    import httpx

    from app import skill_repository

    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        # raw_path, not path: the project id is URL-encoded and `path` decodes it.
        route = request.url.raw_path.decode().split("?")[0]
        seen.append(route)
        project = "/api/v4/projects/qhu%2Fmstr-dev-skills"
        if route == project:
            return httpx.Response(200, json={"default_branch": "master"})
        if route == f"{project}/repository/branches":
            return httpx.Response(200, json=[{"name": "master"}, {"name": "dev"}])
        # Anything else is a path this client should never ask for.
        return httpx.Response(404, json={})

    async def fake_open(self):
        return httpx.AsyncClient(transport=httpx.MockTransport(handler))

    monkeypatch.setattr(skill_repository.SkillRepository, "_open", fake_open)

    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "gitlab@example.test", "password": "gitlab-password-1"},
        ).json()["access_token"]
    }
    # A public repository needs no token at all.
    configured = client.put(
        "/api/v1/skill-repository",
        headers=headers,
        json={
            "url": "http://tec-l-1203160.labs.microstrategy.com/qhu/mstr-dev-skills",
            "visibility": "public",
        },
    )
    assert configured.status_code == 200
    assert configured.json()["provider"] == "gitlab"
    assert configured.json()["token_configured"] is False

    listed = client.get("/api/v1/skill-repository/branches", headers=headers)
    assert listed.status_code == 200
    assert listed.json() == {"default_branch": "master", "branches": ["dev", "master"]}
    # The bug this covers: /projects/:id/branches is not a GitLab endpoint.
    assert "/api/v4/projects/qhu%2Fmstr-dev-skills/branches" not in seen


def test_a_room_reports_the_agents_it_is_waiting_on(client) -> None:
    """A dispatched prompt shows as in progress until the agent answers."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "typing@example.test", "password": "typing-password-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "typing"}
    ).json()["api_key"]

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-typing",
                "version": "1.0.0",
                "capacity": 1,
                "capabilities": {},
            }
        )
        agent_id = agent_receive(ws)["agent_id"]
        room_id = client.get("/api/v1/rooms", headers=headers).json()["items"][0][
            "room_id"
        ]

        listed = client.get(f"/api/v1/rooms/{room_id}/messages", headers=headers)
        assert listed.json()["working"] == []

        assert (
            client.post(
                f"/api/v1/rooms/{room_id}/messages",
                headers=headers,
                json={"text": "@worker-typing please look"},
            ).status_code
            == 202
        )
        prompt = agent_receive(ws)
        assert prompt["type"] == "PROMPT"
        # Dispatched and not yet answered: the room is waiting on this agent.
        assert client.get(f"/api/v1/rooms/{room_id}/messages", headers=headers).json()[
            "working"
        ] == [agent_id]

        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": prompt["delivery_id"],
                "status": "completed",
                "final_text": "## Done\nLooked at it.",
            }
        )
        # The status update and the reply are two writes, so wait for the later one.
        for _ in range(40):
            body = client.get(
                f"/api/v1/rooms/{room_id}/messages", headers=headers
            ).json()
            if len(body["items"]) > 1:
                break
            time.sleep(0.05)
        assert body["working"] == []
        # The reply is markdown, and reaches the browser unrendered.
        assert body["items"][-1]["text"] == "## Done\nLooked at it."


def test_threads_queue_when_busy_and_compact_when_there_are_too_many(client) -> None:
    """Queue on BUSY, compact the oldest thread, revive it, delete it."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "threads@example.test", "password": "threads-password-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "threads"}
    ).json()["api_key"]

    def stream_of(agent_id):
        return [
            item["text"]
            for item in client.get(
                f"/api/v1/agents/{agent_id}/messages", headers=headers
            ).json()["items"]
        ]

    def finish(ws, delivery_id, conversation_id, text, *, agent_id=None):
        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": delivery_id,
                "conversation_id": conversation_id,
                "status": "completed",
                "final_text": text,
            }
        )
        # A frame is handled asynchronously, so the reply is not recorded when this
        # returns. Sending the next message before it lands is what used to interleave
        # the two exchanges: the transcript is ordered by when each message was written.
        if not agent_id:
            return
        for _ in range(40):
            if text in stream_of(agent_id):
                return
            time.sleep(0.05)
        raise AssertionError(f"the reply {text!r} was never recorded")

    def say(agent_id, text, thread_id=None):
        body = {"text": text}
        if thread_id:
            body["thread_id"] = thread_id
        return client.post(
            f"/api/v1/agents/{agent_id}/prompts", headers=headers, json=body
        ).json()

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-threads",
                "version": "1.0.0",
                # One slot, and one live thread per slot, so both bounds are reachable.
                "capacity": 1,
                "capabilities": {},
            }
        )
        agent_id = agent_receive(ws)["agent_id"]

        # Two top-level messages, each of which can carry a thread.
        first = say(agent_id, "one")
        assert agent_receive_type(ws, "PROMPT")["conversation_id"] == agent_id
        finish(ws, first["delivery_id"], agent_id, "done one", agent_id=agent_id)
        second = say(agent_id, "two")
        assert agent_receive_type(ws, "PROMPT")["conversation_id"] == agent_id
        finish(ws, second["delivery_id"], agent_id, "done two", agent_id=agent_id)

        stream = client.get(
            f"/api/v1/agents/{agent_id}/messages", headers=headers
        ).json()["items"]
        assert [item["text"] for item in stream] == [
            "one",
            "done one",
            "two",
            "done two",
        ]

        alpha = client.post(
            f"/api/v1/messages/{stream[0]['message_id']}/threads", headers=headers
        ).json()
        beta = client.post(
            f"/api/v1/messages/{stream[2]['message_id']}/threads", headers=headers
        ).json()

        # A prompt in the first thread occupies the only slot.
        in_alpha = say(agent_id, "alpha work", alpha["thread_id"])
        assert agent_receive_type(ws, "PROMPT")["conversation_id"] == alpha["thread_id"]

        # A prompt in the second is refused, and parked rather than lost.
        in_beta = say(agent_id, "beta work", beta["thread_id"])
        refused = agent_receive_type(ws, "PROMPT")
        ws.send_json(
            {
                "type": "BUSY",
                "delivery_id": refused["delivery_id"],
                "conversation_id": refused["conversation_id"],
                "reason": "capacity",
            }
        )
        for _ in range(40):
            state = client.get(
                f"/api/v1/threads/{beta['thread_id']}/messages", headers=headers
            ).json()
            if state["pending"] == ["queued"]:
                break
            time.sleep(0.05)
        assert state["pending"] == ["queued"]

        # Freeing the slot re-sends it.
        finish(ws, in_alpha["delivery_id"], alpha["thread_id"], "alpha done")
        resent = agent_receive_type(ws, "PROMPT")
        assert resent["delivery_id"] == in_beta["delivery_id"]
        assert resent["conversation_id"] == beta["thread_id"]

        # Two live threads against a bound of one: the older idle one is compacted.
        finish(ws, in_beta["delivery_id"], beta["thread_id"], "beta done")
        compact = agent_receive_type(ws, "COMPACT_THREAD")
        assert compact["conversation_id"] == alpha["thread_id"]
        ws.send_json(
            {
                "type": "THREAD_COMPACTED",
                "conversation_id": alpha["thread_id"],
                "memory_id": "memory-1",
                "summary": "Alpha was about one.",
            }
        )
        for _ in range(40):
            view = client.get(
                f"/api/v1/threads/{alpha['thread_id']}/messages", headers=headers
            ).json()
            if view["thread"]["status"] == "compacted":
                break
            time.sleep(0.05)
        assert view["thread"]["status"] == "compacted"
        # The transcript survives; only the agent's session was discarded.
        assert [item["text"] for item in view["items"]] == ["alpha work", "alpha done"]
        assert view["parent"]["text"] == "one"

        # Reviving replays the agent's own summary ahead of the new prompt.
        say(agent_id, "carry on", alpha["thread_id"])
        revived = agent_receive_type(ws, "PROMPT")
        assert revived["conversation_id"] == alpha["thread_id"]
        assert "Alpha was about one." in revived["text"]
        assert revived["text"].endswith("carry on")

        # Deleting takes the replies and asks the agent to drop its session.
        assert (
            client.delete(
                f"/api/v1/threads/{beta['thread_id']}", headers=headers
            ).status_code
            == 200
        )
        assert (
            agent_receive_type(ws, "DELETE_THREAD")["conversation_id"]
            == beta["thread_id"]
        )
        assert (
            client.get(
                f"/api/v1/threads/{beta['thread_id']}/messages", headers=headers
            ).status_code
            == 404
        )
        # The message it hung off is untouched.
        remaining = client.get(
            f"/api/v1/agents/{agent_id}/messages", headers=headers
        ).json()["items"]
        assert [item["text"] for item in remaining][:3] == ["one", "done one", "two"]


def test_a_thread_on_an_agent_message_replies_to_that_agent(client) -> None:
    """No mention needed: replying in an agent's thread is replying to that agent."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "reply@example.test", "password": "reply-password-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "reply"}
    ).json()["api_key"]

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-reply",
                "version": "1.0.0",
                "capacity": 2,
                "capabilities": {},
            }
        )
        agent_receive(ws)
        room_id = client.get("/api/v1/rooms", headers=headers).json()["items"][0][
            "room_id"
        ]
        client.post(
            f"/api/v1/rooms/{room_id}/messages",
            headers=headers,
            json={"text": "@worker-reply take a look"},
        )
        prompt = agent_receive_type(ws, "PROMPT")
        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": prompt["delivery_id"],
                "conversation_id": room_id,
                "status": "completed",
                "final_text": "Looked.",
            }
        )
        for _ in range(40):
            items = client.get(
                f"/api/v1/rooms/{room_id}/messages", headers=headers
            ).json()["items"]
            if len(items) > 1:
                break
            time.sleep(0.05)
        reply = items[-1]
        assert reply["author_type"] == "agent"

        thread = client.post(
            f"/api/v1/messages/{reply['message_id']}/threads", headers=headers
        ).json()
        # No mention in the text at all.
        assert (
            client.post(
                f"/api/v1/threads/{thread['thread_id']}/messages",
                headers=headers,
                json={"text": "why?"},
            ).status_code
            == 202
        )
        followup = agent_receive_type(ws, "PROMPT")
        assert followup["conversation_id"] == thread["thread_id"]
        assert followup["text"] == "why?"

        # While it is running, the agent itself reports that it is working.
        listed = client.get("/api/v1/agents", headers=headers).json()["items"][0]
        assert listed["working"] is True
        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": followup["delivery_id"],
                "conversation_id": thread["thread_id"],
                "status": "completed",
                "final_text": "Because.",
            }
        )
        for _ in range(40):
            listed = client.get("/api/v1/agents", headers=headers).json()["items"][0]
            if not listed["working"]:
                break
            time.sleep(0.05)
        assert listed["working"] is False


def test_a_topic_is_a_thread_from_its_first_message(client) -> None:
    """Starting a conversation opens a thread, so the whole exchange is one session."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "topic@example.test", "password": "topic-password-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "topic"}
    ).json()["api_key"]

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-topic",
                "version": "1.0.0",
                "capacity": 2,
                "capabilities": {},
            }
        )
        agent_receive(ws)
        agent_id = client.get("/api/v1/agents", headers=headers).json()["items"][0][
            "agent_id"
        ]

        opened = client.post(
            f"/api/v1/agents/{agent_id}/topics",
            headers=headers,
            json={"text": "look at the flaky search test\nit fails on CI only"},
        )
        assert opened.status_code == 201
        topic = opened.json()
        # The conversation the agent is given is the thread, not the agent's own stream.
        assert topic["conversation_id"] == topic["thread_id"]
        assert topic["title"] == "look at the flaky search test"
        prompt = agent_receive_type(ws, "PROMPT")
        assert prompt["conversation_id"] == topic["thread_id"]

        # The opening message is the topic on the main stream; the exchange is inside it.
        stream = client.get(
            f"/api/v1/agents/{agent_id}/messages", headers=headers
        ).json()["items"]
        assert [item["message_id"] for item in stream] == [topic["message_id"]]
        assert stream[0]["thread"]["thread_id"] == topic["thread_id"]

        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": prompt["delivery_id"],
                "conversation_id": topic["thread_id"],
                "status": "completed",
                "final_text": "It races on the index refresh.",
            }
        )
        for _ in range(40):
            inside = client.get(
                f"/api/v1/threads/{topic['thread_id']}/messages", headers=headers
            ).json()
            if inside["items"]:
                break
            time.sleep(0.05)
        # The answer is in the thread, and the main stream still holds one message.
        assert [item["text"] for item in inside["items"]] == [
            "It races on the index refresh."
        ]
        assert inside["parent"]["text"].startswith("look at the flaky search test")
        assert (
            len(
                client.get(
                    f"/api/v1/agents/{agent_id}/messages", headers=headers
                ).json()["items"]
            )
            == 1
        )

        # A room topic is the same idea, dispatched by mention.
        room_id = client.get("/api/v1/rooms", headers=headers).json()["items"][0][
            "room_id"
        ]
        room_topic = client.post(
            f"/api/v1/rooms/{room_id}/topics",
            headers=headers,
            json={"text": "@worker-topic release checklist"},
        )
        assert room_topic.status_code == 201
        assert room_topic.json()["deliveries"] == [agent_id]
        assert (
            agent_receive_type(ws, "PROMPT")["conversation_id"]
            == room_topic.json()["thread_id"]
        )


def test_an_agent_may_speak_again_in_a_conversation_nobody_prompted(client) -> None:
    """What a follow-up depends on: a reply is recorded from its conversation id alone.

    An agent that comes back to a conversation on its own — a check it asked to be woken
    for — has no delivery behind it, because nobody typed anything. The reply still has
    to land in that thread, or the person waiting in it never learns the answer.
    """
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "wake@example.test", "password": "wake-password-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "wake"}
    ).json()["api_key"]

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-wake",
                "version": "1.0.0",
                "capacity": 2,
                "capabilities": {},
            }
        )
        agent_receive(ws)
        agent_id = client.get("/api/v1/agents", headers=headers).json()["items"][0][
            "agent_id"
        ]
        topic = client.post(
            f"/api/v1/agents/{agent_id}/topics",
            headers=headers,
            json={"text": "kick off the release build and tell me how it goes"},
        ).json()
        started = agent_receive_type(ws, "PROMPT")
        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": started["delivery_id"],
                "conversation_id": topic["thread_id"],
                "status": "completed",
                "final_text": "Started build 42. I will check back in ten minutes.",
            }
        )

        # Ten minutes later the agent wakes itself: no delivery, nobody asked.
        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": "a-delivery-that-never-existed",
                "conversation_id": topic["thread_id"],
                "status": "completed",
                "final_text": "Build 42 passed.",
            }
        )
        for _ in range(40):
            inside = client.get(
                f"/api/v1/threads/{topic['thread_id']}/messages", headers=headers
            ).json()
            if len(inside["items"]) > 1:
                break
            time.sleep(0.05)
        assert [item["text"] for item in inside["items"]] == [
            "Started build 42. I will check back in ten minutes.",
            "Build 42 passed.",
        ]
        assert all(item["author_type"] == "agent" for item in inside["items"])
        # It is a reply in that conversation, not a new one: the stream still holds the
        # single message the topic was opened with.
        assert (
            len(
                client.get(
                    f"/api/v1/agents/{agent_id}/messages", headers=headers
                ).json()["items"]
            )
            == 1
        )


def test_scheduled_tasks_relay_to_the_agent_and_need_a_current_one(client) -> None:
    """Crontab is agent-owned: the control plane relays, it never stores or schedules.

    The backend has no scheduler by design, so every crontab route is a synchronous
    `AGENT_DATA` round trip. An agent that predates the feature has to say so, or the
    browser would show an empty task list that silently discards everything written to it.
    """
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "cron@example.test", "password": "cron-password-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "cron"}
    ).json()["api_key"]
    stale_key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "stale"}
    ).json()["api_key"]

    with client.websocket_connect("/ws/agent") as stale_ws:
        stale_ws.send_json(
            {
                "type": "REGISTER",
                "api_key": stale_key,
                "name": "worker-stale",
                "version": "1.0.0",
                "capacity": 1,
                "capabilities": {"agent_storage": {"version": 3, "resources": []}},
            }
        )
        stale_id = agent_receive(stale_ws)["agent_id"]
        refused = client.get(f"/api/v1/agents/{stale_id}/crontab", headers=headers)
        assert refused.status_code == 409
        assert (
            refused.json()["detail"]["error"]["code"] == "agent.storage_not_supported"
        )

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-cron",
                "version": "1.0.0",
                "capacity": 1,
                "capabilities": {
                    "agent_storage": {"version": 4, "resources": ["crontab"]}
                },
            }
        )
        agent_id = agent_receive(ws)["agent_id"]

        with ThreadPoolExecutor(max_workers=1) as executor:
            creating = executor.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/crontab",
                headers=headers,
                json={
                    "name": "Nightly sweep",
                    "description": "Check the queue.",
                    "schedule": "0 2 * * *",
                    "skills": ["ops"],
                    "starts_at": None,
                    "ends_at": None,
                    "enabled": True,
                },
            )
            request = agent_receive_type(ws, "AGENT_DATA")
            assert request["operation"] == "cron.create"
            assert request["schedule"] == "0 2 * * *"
            assert request["skills"] == ["ops"]
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": request["request_id"],
                    "ok": True,
                    "result": {"item": {"id": "task-1", "name": request["name"]}},
                }
            )
            created = creating.result(timeout=2)
            assert created.status_code == 201
            assert created.json()["id"] == "task-1"

            # Running on demand returns as soon as the agent has taken the run — which
            # may mean queued behind another: a task can take minutes, and its outcome is
            # read back from the history.
            running = executor.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/crontab/task-1/run",
                headers=headers,
            )
            run_request = agent_receive_type(ws, "AGENT_DATA")
            assert run_request["operation"] == "cron.run"
            assert run_request["task_id"] == "task-1"
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": run_request["request_id"],
                    "ok": True,
                    "result": {"started": False, "queued": True},
                }
            )
            queued_run = running.result(timeout=2)
            assert queued_run.status_code == 202
            assert queued_run.json() == {"started": False, "queued": True}

            # A silent run records itself only in history, which lands when it is
            # already over, so progress is read from the agent's live buffer.
            watching = executor.submit(
                client.get,
                f"/api/v1/agents/{agent_id}/crontab/task-1/progress",
                headers=headers,
            )
            progress_request = agent_receive_type(ws, "AGENT_DATA")
            assert progress_request["operation"] == "cron.progress"
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": progress_request["request_id"],
                    "ok": True,
                    "result": {
                        "task_id": "task-1",
                        "running": True,
                        "waiting": False,
                        "started_at": 1,
                        "output": "half way through",
                        "steps": [{"at": 2, "tool": "bash"}],
                    },
                }
            )
            watched = watching.result(timeout=2)
            assert watched.status_code == 200
            assert watched.json()["output"] == "half way through"
            assert watched.json()["running"] is True

            # A schedule the agent cannot parse is the agent's verdict, not ours.
            rejecting = executor.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/crontab",
                headers=headers,
                json={"name": "Bad", "schedule": "not a schedule"},
            )
            bad_request = agent_receive_type(ws, "AGENT_DATA")
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": bad_request["request_id"],
                    "ok": False,
                    "error": "schedule must have five fields: minute hour day-of-month month day-of-week",
                }
            )
            rejected = rejecting.result(timeout=2)
            assert rejected.status_code == 400
            assert "five fields" in rejected.json()["detail"]["error"]["message"]


def test_publishing_an_agent_skill_creates_or_updates_the_account_copy(client) -> None:
    """An agent's own skill can be promoted, and the two levels stay one skill.

    Which of create or update it is follows from the id in the skill's frontmatter, so a
    copy that came from the account pushes its edits back to the row it came from and a
    locally written one becomes a new row keeping the id it was born with.
    """
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "publish@example.test", "password": "publish-pass-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "publisher"}
    ).json()["api_key"]

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-publish",
                "version": "1.0.0",
                "capacity": 1,
                "capabilities": {
                    "agent_storage": {"version": 5, "resources": ["skills"]}
                },
            }
        )
        agent_id = agent_receive(ws)["agent_id"]
        local_content = (
            "---\nid: agent-minted-1\nname: runbook\ndescription: What we did\n---\n"
            "\n# Runbook\n"
        )

        def answer(expected: str, result: dict) -> dict:
            request = agent_receive(ws)
            assert request["type"] == "AGENT_DATA"
            assert request["operation"] == expected
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": request["request_id"],
                    "ok": True,
                    "result": result,
                }
            )
            return request

        with ThreadPoolExecutor(max_workers=1) as executor:
            publishing = executor.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/skills/agent-skill-1/publish",
                headers=headers,
            )
            answer(
                "skill.get",
                {
                    "item": {
                        "skill_id": "agent-skill-1",
                        "name": "Runbook",
                        "content": local_content,
                        "source": {"scope": "agent"},
                    }
                },
            )
            # The agent is told which row its copy now belongs to, so the next sync
            # updates that directory instead of importing a twin of it.
            adopt = answer("skill.adopt", {"item": {"skill_id": "agent-minted-1"}})
            assert adopt["skill_id"] == "agent-skill-1"
            assert adopt["source_id"] == "agent-minted-1"
            published = publishing.result(timeout=2)

        assert published.status_code == 200
        assert published.json()["outcome"] == "created"
        assert published.json()["linked"] is True
        # The id the skill was born with becomes the account row's own id.
        assert published.json()["skill_id"] == "agent-minted-1"
        # A promoted skill is shared with the agent that wrote it and nothing else.
        assert published.json()["visibility"] == "selected"
        assert published.json()["agent_ids"] == [agent_id]
        assert published.json()["content"] == local_content

        # Publishing the same skill again pushes its edits back to that row rather than
        # growing a second copy of it.
        with ThreadPoolExecutor(max_workers=1) as executor:
            republishing = executor.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/skills/agent-skill-1/publish",
                headers=headers,
            )
            answer(
                "skill.get",
                {
                    "item": {
                        "skill_id": "agent-skill-1",
                        "name": "Runbook",
                        "content": local_content.replace("# Runbook", "# Runbook v2"),
                        "source": {"scope": "account", "id": "agent-minted-1"},
                    }
                },
            )
            answer("skill.adopt", {"item": {"skill_id": "agent-minted-1"}})
            again = republishing.result(timeout=2)

        assert again.json()["outcome"] == "updated"
        assert "# Runbook v2" in again.json()["content"]
        assert len(client.get("/api/v1/skills", headers=headers).json()["items"]) == 1

        # A name another skill already holds is refused, not merged into it.
        client.post(
            "/api/v1/skills",
            headers=headers,
            json={"name": "Taken", "content": "# Taken\n"},
        )
        with ThreadPoolExecutor(max_workers=1) as executor:
            clashing = executor.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/skills/agent-skill-2/publish",
                headers=headers,
            )
            answer(
                "skill.get",
                {
                    "item": {
                        "skill_id": "agent-skill-2",
                        "name": "Taken",
                        "content": "---\nid: agent-minted-2\nname: taken\n---\n# Mine\n",
                        "source": {"scope": "agent"},
                    }
                },
            )
            refused = clashing.result(timeout=2)
        assert refused.status_code == 409
        assert refused.json()["detail"]["error"]["code"] == "skill.duplicate_name"


class BrokenWebSocket(FakeWebSocket):
    async def send_json(self, message: dict) -> None:
        raise ValueError("a socket failing in a way send() does not expect")


async def assert_heartbeats_survive_a_failing_socket() -> None:
    persistence = MongoStore()
    await persistence.start()
    plane = ControlPlane(persistence)
    broken, healthy = BrokenWebSocket(), FakeWebSocket()
    try:
        await plane.register("broken-agent", broken, time.time())  # type: ignore[arg-type]
        await plane.register("healthy-agent", healthy, time.time())  # type: ignore[arg-type]
        await plane.start()
        for _ in range(2):
            ping = await asyncio.wait_for(healthy.messages.get(), 5)
            assert ping["type"] == "PING"
        assert not plane.heartbeat_task.done()
        assert await persistence.redis.get(plane.presence_key("healthy-agent"))
    finally:
        await plane.unregister("broken-agent", broken)  # type: ignore[arg-type]
        await plane.unregister("healthy-agent", healthy)  # type: ignore[arg-type]
        await plane.stop()
        await persistence.close()


def test_one_failing_socket_does_not_stop_every_agents_heartbeat(monkeypatch) -> None:
    """The loop that renews every agent's presence must outlive any one of them.

    It once had no exception guard: one error ended it for good, and from then on every
    agent's lease lapsed ninety seconds after registering, so its next frame was dropped
    with the connection — a scheduled run's report among them.
    """
    monkeypatch.setenv("ZIDANE_HEARTBEAT_INTERVAL_SECONDS", "2")
    asyncio.run(assert_heartbeats_survive_a_failing_socket())


def test_scheduled_run_reports_itself_as_a_resumable_thread(client) -> None:
    """A finished cron run becomes a direct message, a thread, and a session to resume."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "cronreport@example.test", "password": "cron-password-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "cron-report"}
    ).json()["api_key"]

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-cron-report",
                "version": "1.0.0",
                "capacity": 2,
                "capabilities": {},
            }
        )
        agent_id = agent_receive(ws)["agent_id"]

        # The incident this pins: the presence lease lapsed under a healthy socket (a
        # stalled heartbeat loop), and the next frame — this report — was dropped with
        # the connection. The replica still holds the socket, so it reclaims the lease.
        presence = Redis.from_url(os.environ["ZIDANE_REDIS_URL"], decode_responses=True)
        presence.delete(f"zidane:agent:online:{agent_id}")

        conversation = "cron-task-1-9fdf94c3"
        ws.send_json(
            {
                "type": "TASK_REPORT",
                "task_id": "task-1",
                "name": "Nightly CVE sweep",
                "conversation_id": conversation,
                "status": "success",
                "started_at": 1,
                "finished_at": 2,
                "duration_ms": 69_000,
                "prompt": "You are running a scheduled task. Sweep the advisories.",
                "output": "Swept 3 advisories, nothing new.",
                "error": "",
            }
        )

        for _ in range(40):
            stream = client.get(
                f"/api/v1/agents/{agent_id}/messages", headers=headers
            ).json()["items"]
            if stream:
                break
            time.sleep(0.05)
        # The run is announced on the agent's own direct stream, by the agent.
        assert len(stream) == 1
        assert stream[0]["author_type"] == "agent"
        # It says what it is, so the browser renders it as an event rather than prose.
        assert stream[0]["kind"] == "task_report"
        assert stream[0]["outcome"] == "success"
        assert stream[0]["subject"] == "Nightly CVE sweep"
        assert stream[0]["duration"] == "1m 9s"
        assert "Nightly CVE sweep" in stream[0]["text"]
        assert "completed in 1m 9s" in stream[0]["text"]
        assert "Swept 3 advisories" in stream[0]["text"]
        # Acknowledged once recorded, which is what lets the agent stop re-sending it.
        assert (
            agent_receive_type(ws, "TASK_REPORT_ACK")["conversation_id"] == conversation
        )
        assert presence.get(f"zidane:agent:online:{agent_id}")

        # The thread hanging off it holds the run's two turns, in order.
        thread = stream[0]["thread"]
        assert thread["thread_id"] == conversation
        assert thread["title"] == "Nightly CVE sweep"
        view = client.get(
            f"/api/v1/threads/{conversation}/messages", headers=headers
        ).json()
        assert [item["author_type"] for item in view["items"]] == ["user", "agent"]
        # A written message carries no kind; only the control plane's own does.
        assert [item["kind"] for item in view["items"]] == [None, None]
        assert view["items"][0]["text"].endswith("Sweep the advisories.")
        assert view["items"][1]["text"] == "Swept 3 advisories, nothing new."

        # Replying there resumes the very session the task ran in: the thread's id is
        # the conversation id, so the agent reopens that workspace rather than a new one.
        client.post(
            f"/api/v1/agents/{agent_id}/prompts",
            headers=headers,
            json={"text": "what did you skip?", "thread_id": conversation},
        )
        resumed = agent_receive_type(ws, "PROMPT")
        assert resumed["conversation_id"] == conversation
        assert resumed["text"] == "what did you skip?"

        # A redelivered report after a reconnect must not open a second thread.
        ws.send_json(
            {
                "type": "TASK_REPORT",
                "task_id": "task-1",
                "name": "Nightly CVE sweep",
                "conversation_id": conversation,
                "status": "success",
                "duration_ms": 69_000,
                "prompt": "again",
                "output": "again",
            }
        )
        # Already recorded is still recorded: it is acknowledged again, not ignored.
        assert (
            agent_receive_type(ws, "TASK_REPORT_ACK")["conversation_id"] == conversation
        )
        # A failure reports itself too, with its error as the report.
        ws.send_json(
            {
                "type": "TASK_REPORT",
                "task_id": "task-2",
                "name": "Index rebuild",
                "conversation_id": "cron-task-2-11112222",
                "status": "error",
                "duration_ms": 4_100,
                "prompt": "Rebuild the index.",
                "error": "Error: shard 3 unreachable",
            }
        )
        for _ in range(40):
            stream = client.get(
                f"/api/v1/agents/{agent_id}/messages", headers=headers
            ).json()["items"]
            if len(stream) > 1:
                break
            time.sleep(0.05)
        assert len(stream) == 2
        assert "“Index rebuild” failed in 4.1s" in stream[1]["text"]
        assert "shard 3 unreachable" in stream[1]["text"]


def test_chat_activity_counts_what_the_account_did_not_write(client) -> None:
    """The rail's unread badges: a running total per conversation, and when it last moved."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "unread@example.test", "password": "unread-password-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "unread"}
    ).json()["api_key"]
    room_id = client.get("/api/v1/rooms", headers=headers).json()["items"][0]["room_id"]

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-unread",
                "version": "1.0.0",
                "capacity": 2,
                "capabilities": {},
            }
        )
        agent_id = agent_receive(ws)["agent_id"]

        # Nothing said yet: every conversation is listed, at zero.
        activity = client.get("/api/v1/chat/activity", headers=headers).json()
        assert [item["room_id"] for item in activity["rooms"]] == [room_id]
        assert activity["rooms"][0] == {
            "room_id": room_id,
            "messages": 0,
            "last_message_at": None,
            "newest": None,
            "mention": False,
        }
        assert activity["agents"] == [
            {
                "agent_id": agent_id,
                "messages": 0,
                "last_message_at": None,
                "newest": None,
                "mention": False,
            }
        ]
        # Nothing unread, so nothing to open: the inbox lists conversations, not history.
        assert activity["threads"] == []

        # What the account writes is never unread to it.
        client.post(
            f"/api/v1/agents/{agent_id}/prompts",
            headers=headers,
            json={"text": "how are the builds?"},
        )
        delivery = agent_receive_type(ws, "PROMPT")
        assert (
            client.get("/api/v1/chat/activity", headers=headers).json()["agents"][0][
                "messages"
            ]
            == 0
        )

        # The agent's reply is.
        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": delivery["delivery_id"],
                "conversation_id": agent_id,
                "status": "completed",
                "final_text": "all green",
            }
        )
        for _ in range(40):
            direct = client.get("/api/v1/chat/activity", headers=headers).json()[
                "agents"
            ][0]
            if direct["messages"]:
                break
            time.sleep(0.05)
        assert direct["messages"] == 1
        assert direct["last_message_at"] > 0

        # Counts are per conversation: a direct reply is not room activity.
        assert (
            client.get("/api/v1/chat/activity", headers=headers).json()["rooms"][0][
                "messages"
            ]
            == 0
        )


def test_an_unread_conversation_is_listed_with_what_it_needs_to_be_triaged(
    client,
) -> None:
    """The inbox: every conversation with something new, and why it is worth opening."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "inbox@example.test", "password": "inbox-password-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "inbox"}
    ).json()["api_key"]
    # The first read is the moment read tracking starts, and it starts with nothing new.
    assert client.get("/api/v1/chat/activity", headers=headers).json()["threads"] == []

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-inbox",
                "version": "1.0.0",
                "capacity": 2,
                "capabilities": {},
            }
        )
        agent_id = agent_receive(ws)["agent_id"]
        topic = client.post(
            f"/api/v1/agents/{agent_id}/topics",
            headers=headers,
            json={"text": "why is the nightly build red?"},
        ).json()
        prompt = agent_receive_type(ws, "PROMPT")

        # Asked but not yet answered: the conversation is being worked on, and what the
        # account itself wrote is never unread to it.
        working = client.get("/api/v1/chat/activity", headers=headers).json()
        assert working["agents"][0]["messages"] == 0
        assert [item["thread_id"] for item in working["threads"]] == []

        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": prompt["delivery_id"],
                "conversation_id": topic["thread_id"],
                "status": "completed",
                "final_text": "The cache mount went read-only.",
            }
        )
        for _ in range(40):
            activity = client.get("/api/v1/chat/activity", headers=headers).json()
            if activity["threads"]:
                break
            time.sleep(0.05)

        # The reply is unread in its own conversation, not on the agent's main stream:
        # looking at the list of topics cannot read what is inside twenty of them.
        assert activity["agents"][0]["messages"] == 0
        assert len(activity["threads"]) == 1
        conversation = activity["threads"][0]
        assert conversation["thread_id"] == topic["thread_id"]
        assert conversation["title"] == "why is the nightly build red?"
        assert conversation["agent_id"] == agent_id
        assert conversation["messages"] == 1
        assert conversation["working"] is False
        assert conversation["mention"] is False
        assert conversation["newest"]["author_name"] == "worker-inbox"
        assert conversation["newest"]["text"] == "The cache mount went read-only."
        # Nothing the control plane generated, so no event to draw it as.
        assert conversation["newest"]["kind"] is None

        # Reading it is one call for however many conversations were read at once.
        marked = client.put(
            "/api/v1/chat/read",
            headers=headers,
            json={"marks": {f"thread:{topic['thread_id']}": 1}},
        )
        assert marked.status_code == 200
        settled = client.get("/api/v1/chat/activity", headers=headers).json()
        assert settled["threads"] == []
        assert settled["read"][f"thread:{topic['thread_id']}"] == 1


def test_read_marks_are_account_state_and_only_ever_go_up(client) -> None:
    """Read on one machine, read on the next — and no stale tab can un-read it."""
    signup = client.post(
        "/api/v1/auth/signup",
        json={"email": "read-marks@example.test", "password": "read-marks-1"},
    ).json()
    laptop = {"Authorization": "Bearer " + signup["access_token"]}
    room_id = client.get("/api/v1/rooms", headers=laptop).json()["items"][0]["room_id"]
    client.get("/api/v1/chat/activity", headers=laptop)

    client.put(
        "/api/v1/chat/read",
        headers=laptop,
        json={"marks": {f"room:{room_id}": 7}},
    )
    # A tab that still thinks four is where it got to cannot drag the mark back down.
    client.put(
        "/api/v1/chat/read",
        headers=laptop,
        json={"marks": {f"room:{room_id}": 4}},
    )
    assert (
        client.get("/api/v1/chat/activity", headers=laptop).json()["read"][
            f"room:{room_id}"
        ]
        == 7
    )

    # Another browser, signed in to the same account, agrees with the first — which is
    # the whole point of the marks living here rather than in `localStorage`.
    desk = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/login",
            json={"email": "read-marks@example.test", "password": "read-marks-1"},
        ).json()["access_token"]
    }
    assert (
        client.get("/api/v1/chat/activity", headers=desk).json()["read"][
            f"room:{room_id}"
        ]
        == 7
    )

    # Nothing else is writable through this route: a key naming no conversation, or one
    # shaped like a Mongo path, is dropped rather than stored.
    assert client.put(
        "/api/v1/chat/read",
        headers=laptop,
        json={"marks": {"marks.$set": 3, "room:../../etc": 1, "nonsense": 9}},
    ).json() == {"marks": 0}
    assert (
        "nonsense"
        not in client.get("/api/v1/chat/activity", headers=laptop).json()["read"]
    )


def test_an_agent_can_be_given_an_emoji_or_a_picture(client) -> None:
    """An icon is a control-plane record: the agent is never told, and never carries it."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "icons@example.test", "password": "icons-password-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "icons"}
    ).json()["api_key"]

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-icons",
                "version": "1.0.0",
                "capacity": 1,
                "capabilities": {},
            }
        )
        agent_id = agent_receive(ws)["agent_id"]

        # No icon to begin with, and the field is always present so a console can read it.
        listed = client.get("/api/v1/agents", headers=headers).json()["items"][0]
        assert listed["icon"] is None

        emoji = client.put(
            f"/api/v1/agents/{agent_id}/icon",
            headers=headers,
            json={"kind": "emoji", "emoji": "🦊"},
        )
        assert emoji.status_code == 200
        assert emoji.json()["icon"] == {"kind": "emoji", "emoji": "🦊"}
        assert client.get("/api/v1/agents", headers=headers).json()["items"][0][
            "icon"
        ] == {"kind": "emoji", "emoji": "🦊"}

        # A picture replaces it. The listing carries what it is and which version, so a
        # console knows when to re-read it — never the bytes, which are polled past.
        png = base64.b64encode(PNG_PIXEL).decode()
        set_image = client.put(
            f"/api/v1/agents/{agent_id}/icon",
            headers=headers,
            json={"kind": "image", "media_type": "image/png", "data": png},
        ).json()
        assert set_image["icon"]["kind"] == "image"
        assert set_image["icon"]["media_type"] == "image/png"
        version = set_image["icon"]["version"]
        assert version
        listed = client.get("/api/v1/agents", headers=headers).json()["items"][0]
        assert listed["icon"] == {
            "kind": "image",
            "media_type": "image/png",
            "version": version,
        }
        assert "data" not in listed["icon"]

        fetched = client.get(f"/api/v1/agents/{agent_id}/icon", headers=headers)
        assert fetched.status_code == 200
        assert fetched.content == PNG_PIXEL
        assert fetched.headers["content-type"] == "image/png"
        assert fetched.headers["etag"] == f'"{version}"'
        # Asked for again with the tag it already has, it is answered with nothing.
        assert (
            client.get(
                f"/api/v1/agents/{agent_id}/icon",
                headers={**headers, "If-None-Match": f'"{version}"'},
            ).status_code
            == 304
        )

        # What is not an image, or claims to be an image it is not, is refused.
        assert (
            client.put(
                f"/api/v1/agents/{agent_id}/icon",
                headers=headers,
                json={
                    "kind": "image",
                    "media_type": "image/png",
                    "data": "bm90IGEgcG5n",
                },
            ).status_code
            == 400
        )
        assert (
            client.put(
                f"/api/v1/agents/{agent_id}/icon",
                headers=headers,
                json={"kind": "image", "media_type": "text/html", "data": png},
            ).status_code
            == 400
        )
        assert (
            client.put(
                f"/api/v1/agents/{agent_id}/icon",
                headers=headers,
                json={"kind": "emoji", "emoji": "  "},
            ).status_code
            == 400
        )

        # Another account cannot read the picture, and is told the agent does not exist.
        stranger = {
            "Authorization": "Bearer "
            + client.post(
                "/api/v1/auth/signup",
                json={
                    "email": "stranger-icons@example.test",
                    "password": "stranger-1234",
                },
            ).json()["access_token"]
        }
        assert (
            client.get(f"/api/v1/agents/{agent_id}/icon", headers=stranger).status_code
            == 404
        )

        cleared = client.delete(
            f"/api/v1/agents/{agent_id}/icon", headers=headers
        ).json()
        assert cleared["icon"] is None
        assert (
            client.get(f"/api/v1/agents/{agent_id}/icon", headers=headers).status_code
            == 404
        )


def test_a_room_is_deleted_with_everything_said_in_it(client) -> None:
    """Deleting a room takes its conversations with it; the default room stays.

    `list_rooms` recreates a default room the moment none is there, so deleting that one
    would only look like it had worked — it is refused rather than silently undone.
    """
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "rooms@example.test", "password": "rooms-password-1"},
        ).json()["access_token"]
    }
    default_id = client.get("/api/v1/rooms", headers=headers).json()["items"][0][
        "room_id"
    ]
    room_id = client.post(
        "/api/v1/rooms", headers=headers, json={"name": "release-train"}
    ).json()["room_id"]
    thread_id = client.post(
        f"/api/v1/rooms/{room_id}/topics",
        headers=headers,
        json={"text": "who is cutting the release?"},
    ).json()["thread_id"]
    assert (
        client.post(
            f"/api/v1/threads/{thread_id}/messages",
            headers=headers,
            json={"text": "me"},
        ).status_code
        == 202
    )

    refused = client.delete(f"/api/v1/rooms/{default_id}", headers=headers)
    assert refused.status_code == 409
    assert refused.json()["detail"]["error"]["code"] == "room.default"

    assert client.delete(f"/api/v1/rooms/{room_id}", headers=headers).status_code == 200
    assert [
        item["room_id"]
        for item in client.get("/api/v1/rooms", headers=headers).json()["items"]
    ] == [default_id]
    # The conversation opened inside it is gone too, not merely unreachable.
    assert (
        client.get(f"/api/v1/threads/{thread_id}/messages", headers=headers).status_code
        == 404
    )
    assert (
        client.get(f"/api/v1/rooms/{room_id}/messages", headers=headers).status_code
        == 404
    )

    # A stranger is told the room does not exist rather than that it may not be touched.
    stranger = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "stranger-rooms@example.test", "password": "stranger-1234"},
        ).json()["access_token"]
    }
    other = client.post(
        "/api/v1/rooms", headers=headers, json={"name": "private"}
    ).json()["room_id"]
    assert client.delete(f"/api/v1/rooms/{other}", headers=stranger).status_code == 404


def test_a_connector_relays_to_the_agent_and_never_stores_its_values(client) -> None:
    """Connector CRUD is a relay, like agent skills and config maps — not a copy."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "connector@example.test", "password": "connector-pass-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "connector"}
    ).json()["api_key"]

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-connector",
                "version": "1.0.0",
                "capacity": 2,
                "capabilities": {
                    "agent_storage": {"version": 7, "resources": ["connectors"]}
                },
            }
        )
        agent_id = agent_receive(ws)["agent_id"]

        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/connectors",
                headers=headers,
                json={
                    "name": "jira",
                    "content": "---\nname: jira\ndescription: Issues.\n---\n# Jira\n",
                    "title": "Jira",
                    "normal_values": {"JIRA_SITE": "https://acme.atlassian.net"},
                    "secret_values": ["JIRA_TOKEN"],
                    "secret_entries": {"JIRA_TOKEN": "atl-secret-value"},
                    "verify": {
                        "http": {"url": "${JIRA_SITE}/rest/api/3/myself"},
                        "interval_minutes": 360,
                    },
                },
            )
            asked = agent_receive_type(ws, "AGENT_DATA")
            assert asked["operation"] == "connector.create"
            # The value crosses the authenticated channel once, on its way to the agent.
            assert asked["secret_entries"] == {"JIRA_TOKEN": "atl-secret-value"}
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": asked["request_id"],
                    "ok": True,
                    "result": {
                        "item": {
                            "connector_id": "jira",
                            "name": "jira",
                            "title": "Jira",
                            # The agent answers with names, never values.
                            "secret_values": [{"key": "JIRA_TOKEN", "resolved": True}],
                            "status": {
                                "state": "unconfigured",
                                "detail": "never checked",
                            },
                        }
                    },
                }
            )
            created = pending.result(timeout=5)
        assert created.status_code == 201
        assert created.json()["secret_values"] == [
            {"key": "JIRA_TOKEN", "resolved": True}
        ]
        assert "atl-secret-value" not in created.text

        # Verifying asks the agent to check its own credential; the backend never
        # touches the remote service.
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/connectors/jira/verify",
                headers=headers,
            )
            asked = agent_receive_type(ws, "AGENT_DATA")
            assert asked["operation"] == "connector.verify"
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": asked["request_id"],
                    "ok": True,
                    "result": {
                        "item": {
                            "connector_id": "jira",
                            "name": "jira",
                            "status": {"state": "pass", "status_code": 200},
                        }
                    },
                }
            )
            checked = pending.result(timeout=5)
        assert checked.status_code == 200
        assert checked.json()["status"]["state"] == "pass"


def test_an_agent_older_than_connectors_is_told_to_upgrade(client) -> None:
    """A version 6 agent has no connector store; say so rather than relaying into a void."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "oldagent@example.test", "password": "old-agent-pass-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "old"}
    ).json()["api_key"]

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-old",
                "version": "1.0.0",
                "capacity": 1,
                "capabilities": {"agent_storage": {"version": 6, "resources": []}},
            }
        )
        agent_id = agent_receive(ws)["agent_id"]
        refused = client.get(f"/api/v1/agents/{agent_id}/connectors", headers=headers)
        assert refused.status_code == 409
        assert (
            refused.json()["detail"]["error"]["code"] == "agent.storage_not_supported"
        )


def test_a_lapsed_connector_becomes_an_event_on_the_agents_stream(client) -> None:
    """The agent owns the timer; the control plane records only what changed."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "lapsed@example.test", "password": "lapsed-pass-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "lapsed"}
    ).json()["api_key"]

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-lapsed",
                "version": "1.0.0",
                "capacity": 1,
                "capabilities": {"agent_storage": {"version": 7, "resources": []}},
            }
        )
        agent_id = agent_receive(ws)["agent_id"]

        ws.send_json(
            {
                "type": "CONNECTOR_STATUS",
                "connector": "jira",
                "title": "Jira",
                "transition": "failed",
                "state": "fail",
                "previous_state": "pass",
                "detail": "expected 200, got 401 from acme.atlassian.net",
                "status_code": 401,
                "checked_at": "2026-09-18T09:00:00.000Z",
            }
        )
        for _ in range(40):
            stream = client.get(
                f"/api/v1/agents/{agent_id}/messages", headers=headers
            ).json()["items"]
            if stream:
                break
            time.sleep(0.05)

        # An event card, not speech: the same path a scheduled run's report takes.
        assert len(stream) == 1
        assert stream[0]["kind"] == "connector_status"
        assert stream[0]["outcome"] == "error"
        assert stream[0]["subject"] == "Jira"
        assert "401" in stream[0]["text"]
        # No thread: a broken token is not a conversation to resume.
        assert stream[0]["thread"] is None

        # Redelivered after a reconnect, the same check must not post a second card.
        ws.send_json(
            {
                "type": "CONNECTOR_STATUS",
                "connector": "jira",
                "title": "Jira",
                "transition": "failed",
                "state": "fail",
                "previous_state": "pass",
                "detail": "expected 200, got 401 from acme.atlassian.net",
                "status_code": 401,
                "checked_at": "2026-09-18T09:00:00.000Z",
            }
        )
        # Recovery is its own event, so the rail stops showing a problem that is fixed.
        ws.send_json(
            {
                "type": "CONNECTOR_STATUS",
                "connector": "jira",
                "title": "Jira",
                "transition": "recovered",
                "state": "pass",
                "previous_state": "fail",
                "detail": "200 from acme.atlassian.net",
                "status_code": 200,
                "checked_at": "2026-09-18T15:00:00.000Z",
            }
        )
        for _ in range(40):
            stream = client.get(
                f"/api/v1/agents/{agent_id}/messages", headers=headers
            ).json()["items"]
            if len(stream) > 1:
                break
            time.sleep(0.05)
        assert len(stream) == 2
        assert stream[1]["outcome"] == "success"
        assert "working again" in stream[1]["text"]


def test_a_catalog_template_is_copied_into_the_account_never_linked(client) -> None:
    """Adding a shipped connector fills it in and hands the account an ordinary row."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "catalog@example.test", "password": "catalog-pass-1"},
        ).json()["access_token"]
    }

    catalog = client.get("/api/v1/connector-catalog", headers=headers).json()["items"]
    names = {item["template"] for item in catalog}
    assert {"github", "gitlab", "jenkins", "jira", "confluence", "http-bearer"} <= names
    # Every shipped template declares where the picker files it, so a new one needs no
    # console change to land in the right section.
    for item in catalog:
        assert item["category"], f"{item['template']} declares no category"
    gitlab = next(item for item in catalog if item["template"] == "gitlab")
    assert gitlab["category"] == "Development"
    assert {declared["key"] for declared in gitlab["inputs"]} == {
        "GITLAB_URL",
        "GITLAB_TOKEN",
        # Cloning over SSH is optional and additive: the token alone is still a whole
        # connector, so none of these may be required.
        "GITLAB_SSH_KEY",
        "GITLAB_SSH_HOST",
        "GITLAB_SSH_PORT",
        "GITLAB_SSH_KNOWN_HOSTS",
    }
    for declared in gitlab["inputs"]:
        if declared["key"].startswith("GITLAB_SSH_"):
            assert not declared.get("required"), declared["key"]
    # A key has newlines in it, and an <input> strips them out of a paste without
    # saying so. The template declares the shape; the console draws a textarea for it.
    key_field = next(d for d in gitlab["inputs"] if d["key"] == "GITLAB_SSH_KEY")
    assert key_field["secret"] and key_field["multiline"]
    # Namespaced away from GitHub's, so an account can hold both. One value name has one
    # owner, and two forge connectors sharing GH_TOKEN would refuse to coexist.
    github = next(item for item in catalog if item["template"] == "github")
    assert not {declared["key"] for declared in github["inputs"]} & {
        declared["key"] for declared in gitlab["inputs"]
    }
    # Jenkins is a username and that user's API token over basic auth — three fields,
    # none of them optional, and a value namespace nothing else in the catalog claims.
    jenkins = next(item for item in catalog if item["template"] == "jenkins")
    assert jenkins["category"] == "Development"
    assert jenkins["verify_kind"] == "http"
    assert {declared["key"] for declared in jenkins["inputs"]} == {
        "JENKINS_URL",
        "JENKINS_USER",
        "JENKINS_TOKEN",
    }
    assert all(declared.get("required") for declared in jenkins["inputs"])
    assert [d["key"] for d in jenkins["inputs"] if d.get("secret")] == ["JENKINS_TOKEN"]
    jira = next(item for item in catalog if item["template"] == "jira")
    assert jira["verify_kind"] == "http"
    # The form is drawn from the template's declared inputs.
    assert {declared["key"] for declared in jira["inputs"]} == {
        "JIRA_SITE",
        "JIRA_EMAIL",
        "JIRA_TOKEN",
    }

    # A value that does not match the template's pattern is refused with the label the
    # person actually saw, not the variable name.
    bad = client.post(
        "/api/v1/connectors/from-template",
        headers=headers,
        json={
            "template": "jira",
            "values": {
                "JIRA_SITE": "https://acme.atlassian.net/jira",
                "JIRA_EMAIL": "you@acme.com",
                "JIRA_TOKEN": "atl-secret-value",
            },
        },
    )
    assert bad.status_code == 400
    assert bad.json()["detail"]["error"]["code"] == "connector.invalid_value"

    # A required value nobody supplied is named.
    missing = client.post(
        "/api/v1/connectors/from-template",
        headers=headers,
        json={
            "template": "jira",
            "values": {"JIRA_SITE": "https://acme.atlassian.net"},
        },
    )
    assert missing.status_code == 400
    assert missing.json()["detail"]["error"]["code"] == "connector.missing_value"

    created = client.post(
        "/api/v1/connectors/from-template",
        headers=headers,
        json={
            "template": "jira",
            "values": {
                "JIRA_SITE": "https://acme.atlassian.net",
                "JIRA_EMAIL": "you@acme.com",
                "JIRA_TOKEN": "atl-secret-value",
            },
            "expires_at": "2027-01-01T00:00:00Z",
        },
    )
    assert created.status_code == 201
    row = created.json()
    # Ordinary values inline, the secret by name only — never back to the browser.
    assert row["normal_values"]["JIRA_SITE"] == "https://acme.atlassian.net"
    assert row["secret_values"] == [{"key": "JIRA_TOKEN", "configured": True}]
    assert "atl-secret-value" not in created.text
    # The verify probe comes from the template, and the expiry from the person.
    assert row["verify"]["http"]["url"] == "${JIRA_SITE}/rest/api/3/myself"
    assert row["expires"]["at"] == "2027-01-01T00:00:00Z"
    # Provenance for a nudge — it is a copy, not a link.
    assert row["source"] == {
        "scope": "catalog",
        "template": "jira",
        "version": "2026.09",
    }
    # And the row's own id travels in the file, as a skill's does.
    assert f"id: {row['connector_id']}" in row["content"]

    listed = client.get("/api/v1/connectors", headers=headers).json()["items"]
    assert [item["name"] for item in listed] == ["jira"]
    # Adding the same template twice needs a name of its own.
    again = client.post(
        "/api/v1/connectors/from-template",
        headers=headers,
        json={
            "template": "jira",
            "values": {
                "JIRA_SITE": "https://other.atlassian.net",
                "JIRA_EMAIL": "you@acme.com",
                "JIRA_TOKEN": "second-value",
            },
        },
    )
    assert again.status_code == 409
    assert (
        client.delete(
            f"/api/v1/connectors/{row['connector_id']}", headers=headers
        ).status_code
        == 200
    )


def test_the_jenkins_template_is_filled_in_from_three_fields(client) -> None:
    """A controller URL, a user id, and that user's API token — nothing else.

    The URL is the one field a person gets wrong, because every Jenkins link they have
    ends in a slash and the probe appends its own path. The pattern refuses it in the
    field they are looking at rather than producing a connector whose health check 404s
    on `//api/json` forever.
    """
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "jenkins@example.test", "password": "jenkins-pass-1"},
        ).json()["access_token"]
    }
    values = {
        "JENKINS_URL": "https://jenkins.example.com",
        "JENKINS_USER": "jdoe",
        "JENKINS_TOKEN": "11abcdef0123456789abcdef0123456789",
    }

    trailing = client.post(
        "/api/v1/connectors/from-template",
        headers=headers,
        json={
            "template": "jenkins",
            "values": {**values, "JENKINS_URL": values["JENKINS_URL"] + "/"},
        },
    )
    assert trailing.status_code == 400
    assert trailing.json()["detail"]["error"]["code"] == "connector.invalid_value"
    assert "Jenkins URL" in trailing.json()["detail"]["error"]["message"]

    # A context path is part of the URL, because a controller behind one answers
    # nowhere else and the template has no second field for it.
    prefixed = client.post(
        "/api/v1/connectors/from-template",
        headers=headers,
        json={
            "template": "jenkins",
            "name": "ci",
            "values": {**values, "JENKINS_URL": "http://ci.internal:8080/jenkins"},
        },
    )
    assert prefixed.status_code == 201, prefixed.text
    assert (
        prefixed.json()["normal_values"]["JENKINS_URL"]
        == "http://ci.internal:8080/jenkins"
    )

    created = client.post(
        "/api/v1/connectors/from-template",
        headers=headers,
        json={"template": "jenkins", "values": values},
    )
    assert created.status_code == 201, created.text
    row = created.json()
    # The username is an ordinary value; only the token is a secret, and it never comes
    # back to the browser.
    assert row["normal_values"] == {
        "JENKINS_URL": "https://jenkins.example.com",
        "JENKINS_USER": "jdoe",
    }
    assert row["secret_values"] == [{"key": "JENKINS_TOKEN", "configured": True}]
    assert values["JENKINS_TOKEN"] not in created.text
    # Basic auth with the token as the password, and a probe small enough that a
    # controller with a thousand jobs does not answer it with megabytes.
    assert row["verify"]["http"]["url"] == "${JENKINS_URL}/api/json?tree=mode"
    assert row["verify"]["http"]["auth"] == {
        "type": "basic",
        "username": "${JENKINS_USER}",
        "password": "${JENKINS_TOKEN}",
    }
    # Nothing expires on its own, so the field is offered and left empty.
    assert not (row["expires"] or {}).get("at")


def test_account_connectors_sync_to_the_agents_that_may_see_them(client) -> None:
    """Visibility decides what reaches an agent, and revoking it takes the copy back."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "connsync@example.test", "password": "conn-sync-pass-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "sync"}
    ).json()["api_key"]

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-conn-sync",
                "version": "1.0.0",
                "capacity": 1,
                "capabilities": {"agent_storage": {"version": 7, "resources": []}},
            }
        )
        agent_id = agent_receive(ws)["agent_id"]

        made = client.post(
            "/api/v1/connectors",
            headers=headers,
            json={
                "name": "wiki",
                "content": "---\nname: wiki\ndescription: The wiki.\n---\n# Wiki\n",
                "title": "Wiki",
                "normal_values": {"WIKI_SITE": "https://wiki.example"},
                "secret_values": {"WIKI_TOKEN": "wiki-secret-value"},
                "verify": {"http": {"url": "${WIKI_SITE}/me"}, "interval_minutes": 360},
                "visibility": "none",
            },
        ).json()

        # Visible to nobody: the sync carries nothing.
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/account-sync",
                headers=headers,
            )
            asked = agent_receive_type(ws, "AGENT_DATA")
            assert asked["operation"] == "account.refresh"
            assert asked["connectors"] == []
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": asked["request_id"],
                    "ok": True,
                    "result": {
                        "connectors": {"created": 0, "updated": 0, "removed": 1}
                    },
                }
            )
            pending.result(timeout=5)

        # Shared with everything: the value is decrypted for the agent channel alone.
        client.put(
            f"/api/v1/connectors/{made['connector_id']}",
            headers=headers,
            json={
                "name": "wiki",
                "content": "---\nname: wiki\ndescription: The wiki.\n---\n# Wiki\n",
                "title": "Wiki",
                "normal_values": {"WIKI_SITE": "https://wiki.example"},
                # A null keeps the stored value rather than re-entering it.
                "secret_values": {"WIKI_TOKEN": None},
                "verify": {"http": {"url": "${WIKI_SITE}/me"}, "interval_minutes": 360},
                "visibility": "all",
            },
        )
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/account-sync",
                headers=headers,
            )
            asked = agent_receive_type(ws, "AGENT_DATA")
            sent = asked["connectors"]
            assert len(sent) == 1
            assert sent[0]["source_id"] == made["connector_id"]
            assert sent[0]["secret_values"] == ["WIKI_TOKEN"]
            assert sent[0]["secret_entries"] == {"WIKI_TOKEN": "wiki-secret-value"}
            # The account's row id is stamped into the file it sends.
            assert f"id: {made['connector_id']}" in sent[0]["content"]
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": asked["request_id"],
                    "ok": True,
                    "result": {
                        "connectors": {"created": 1, "updated": 0, "removed": 0}
                    },
                }
            )
            synced = pending.result(timeout=5)
        assert synced.status_code == 200
        # The browser never sees the value on the way back out.
        readback = client.get(
            f"/api/v1/connectors/{made['connector_id']}", headers=headers
        )
        assert "wiki-secret-value" not in readback.text
        assert readback.json()["secret_values"] == [
            {"key": "WIKI_TOKEN", "configured": True}
        ]


def test_an_agent_asks_for_its_account_resources_and_the_server_answers(client) -> None:
    """The timer is the agent's. The control plane still schedules nothing."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "autosync@example.test", "password": "auto-sync-pass-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "autosync"}
    ).json()["api_key"]

    client.post(
        "/api/v1/skills",
        headers=headers,
        json={
            "name": "runbook",
            "content": "---\nname: runbook\ndescription: What to do.\n---\n",
            "visibility": "all",
        },
    )

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-autosync",
                "version": "1.0.0",
                "capacity": 1,
                "capabilities": {"agent_storage": {"version": 7, "resources": []}},
            }
        )
        agent_receive(ws)  # registered; this agent is identified by its socket

        # The agent asks. Nothing on the server was waiting for a clock.
        ws.send_json({"type": "ACCOUNT_SYNC_REQUEST", "reason": "timer"})
        asked = agent_receive_type(ws, "AGENT_DATA")
        assert asked["operation"] == "account.refresh"
        assert [item["name"] for item in asked["skills"]] == ["runbook"]
        # Every kind travels, not only the one that prompted the ask.
        assert asked["configs"] == []
        assert asked["connectors"] == []
        assert asked["knowledge"] == []
        ws.send_json(
            {
                "type": "AGENT_DATA_RESULT",
                "request_id": asked["request_id"],
                "ok": True,
                "result": {"skills": {"created": 1, "updated": 0, "removed": 0}},
            }
        )

        # Asking again is cheap and idempotent — the agent may ask whenever it likes.
        ws.send_json({"type": "ACCOUNT_SYNC_REQUEST", "reason": "reconnect"})
        again = agent_receive_type(ws, "AGENT_DATA")
        assert again["operation"] == "account.refresh"
        assert again["request_id"] != asked["request_id"]
        ws.send_json(
            {
                "type": "AGENT_DATA_RESULT",
                "request_id": again["request_id"],
                "ok": True,
                "result": {},
            }
        )


def test_a_sync_request_carries_what_that_agent_may_see_and_no_more(client) -> None:
    """The frame path and the clicked route must not disagree about visibility."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "syncscope@example.test", "password": "sync-scope-pass-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "scoped"}
    ).json()["api_key"]

    client.post(
        "/api/v1/skills",
        headers=headers,
        json={
            "name": "hidden",
            "content": "---\nname: hidden\ndescription: Not for you.\n---\n",
            "visibility": "none",
        },
    )
    client.post(
        "/api/v1/skills",
        headers=headers,
        json={
            "name": "shared",
            "content": "---\nname: shared\ndescription: For everyone.\n---\n",
            "visibility": "all",
        },
    )

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-scoped",
                "version": "1.0.0",
                "capacity": 1,
                "capabilities": {"agent_storage": {"version": 7, "resources": []}},
            }
        )
        agent_id = agent_receive(ws)["agent_id"]

        ws.send_json({"type": "ACCOUNT_SYNC_REQUEST", "reason": "timer"})
        asked = agent_receive_type(ws, "AGENT_DATA")
        assert [item["name"] for item in asked["skills"]] == ["shared"]
        ws.send_json(
            {
                "type": "AGENT_DATA_RESULT",
                "request_id": asked["request_id"],
                "ok": True,
                "result": {},
            }
        )

        # And the clicked route sends exactly the same thing, from the same builder.
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/account-sync",
                headers=headers,
            )
            clicked = agent_receive_type(ws, "AGENT_DATA")
            assert [item["name"] for item in clicked["skills"]] == ["shared"]
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": clicked["request_id"],
                    "ok": True,
                    "result": {},
                }
            )
            assert pending.result(timeout=5).status_code == 200


def test_a_template_with_a_name_token_can_be_added_more_than_once(client) -> None:
    """Two git-ssh connectors, two hosts, two sets of value names that cannot collide."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "twossh@example.test", "password": "two-ssh-pass-1"},
        ).json()["access_token"]
    }

    template = client.get("/api/v1/connector-catalog/git-ssh", headers=headers).json()
    # The template declares placeholders, not fixed names — that is what lets it be
    # instantiated per host.
    assert {declared["key"] for declared in template["inputs"]} == {
        "GIT_{NAME}_HOST",
        "GIT_{NAME}_PORT",
        "GIT_{NAME}_USER",
        "GIT_{NAME}_KEY",
        "GIT_{NAME}_KNOWN_HOSTS",
    }
    assert template["verify_kind"] == "shell"

    def add(name: str, host: str, port: str) -> dict:
        response = client.post(
            "/api/v1/connectors/from-template",
            headers=headers,
            json={
                "template": "git-ssh",
                "name": name,
                "values": {
                    "GIT_{NAME}_HOST": host,
                    "GIT_{NAME}_PORT": port,
                    "GIT_{NAME}_KEY": f"-----BEGIN OPENSSH PRIVATE KEY-----\nkey-for-{name}\n-----END OPENSSH PRIVATE KEY-----\n",
                },
            },
        )
        assert response.status_code == 201, response.text
        return response.json()

    labs = add("labs", "tec-l-1203160.labs.microstrategy.com", "22222")
    other = add("bitbucket", "git.example.com", "7999")

    # Each instance owns value names of its own, derived from its connector name.
    assert (
        labs["normal_values"]["GIT_LABS_HOST"] == "tec-l-1203160.labs.microstrategy.com"
    )
    assert labs["normal_values"]["GIT_LABS_PORT"] == "22222"
    assert labs["secret_values"] == [{"key": "GIT_LABS_KEY", "configured": True}]
    assert other["normal_values"]["GIT_BITBUCKET_HOST"] == "git.example.com"
    assert other["secret_values"] == [{"key": "GIT_BITBUCKET_KEY", "configured": True}]

    # Nothing is shared, so the one-owner-per-value rule on the agent is never tripped.
    assert not set(labs["normal_values"]) & set(other["normal_values"])

    # The health check and the instructions name the variables that exist, not the
    # placeholder — an agent reading this has nothing left to resolve.
    assert "GIT_LABS_KEY" in labs["verify"]["shell"]["command"]
    assert "{NAME}" not in json.dumps(labs["verify"])
    assert "$GIT_LABS_HOST" in labs["content"]
    assert "{NAME}" not in labs["content"]
    assert "GIT_BITBUCKET_KEY" in other["verify"]["shell"]["command"]

    # And the key itself never comes back out.
    assert (
        "key-for-labs"
        not in client.get(
            f"/api/v1/connectors/{labs['connector_id']}", headers=headers
        ).text
    )

    # A name that would make no usable variable name is refused rather than silently
    # mangled. The connector-name pattern catches this one first, which is why the slug
    # guard behind it is defence in depth rather than the only thing standing there.
    refused = client.post(
        "/api/v1/connectors/from-template",
        headers=headers,
        json={
            "template": "git-ssh",
            "name": "___",
            "values": {"GIT_{NAME}_HOST": "h.example.com", "GIT_{NAME}_KEY": "k"},
        },
    )
    assert refused.status_code in (400, 422)

    # Punctuation in a name still yields a clean variable name.
    dotted = add("ci.internal", "ci.example.com", "22")
    assert "GIT_CI_INTERNAL_HOST" in dotted["normal_values"]


def test_a_health_check_only_interpolates_values_that_are_always_set() -> None:
    """A probe may name an optional value only where instantiation can prune it.

    The agent refuses to run a probe until every `${NAME}` in it resolves — an unset
    one is neither a failure to chase nor a pass to trust. So interpolating an optional
    field takes the whole health check down for every connector that did not fill it
    in, including the part that checks the service answers at all.

    Two ways out, and no third. An optional credential may appear in the `auth` block
    or in a header, which `without_unset_auth` removes when nothing supplies it. An
    optional value anywhere else — the URL, the expected status — must instead be read
    from the environment inside a shell probe (`$NAME`, or `${NAME:-default}`), which
    the interpolation pass does not see.
    """
    from app.main import read_catalog

    for slug, template in read_catalog().items():
        verify = template.get("verify") or {}
        if not verify:
            continue
        always_set = {
            declared["key"]
            for declared in template.get("inputs", [])
            if declared.get("required") or declared.get("default")
        }
        probe = dict(verify.get("http") or {})
        # What pruning can reach, and therefore what may name an optional value.
        probe.pop("auth", None)
        probe.pop("headers", None)
        rest = {**verify, "http": probe} if verify.get("http") else verify
        for name in re.findall(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}", json.dumps(rest)):
            assert name in always_set, (
                f"{slug}'s health check interpolates {name} outside its auth block and "
                "headers, where nothing can prune it — read it from the environment "
                "inside a shell probe instead"
            )


def test_a_forge_connector_can_carry_an_ssh_key_without_needing_one(client) -> None:
    """The SSH fields are additive: the token alone is still a whole connector."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "forgessh@example.test", "password": "forge-ssh-pass-1"},
        ).json()["access_token"]
    }
    key = (
        "-----BEGIN OPENSSH PRIVATE KEY-----\n"
        "b3BlbnNzaC1rZXktdjEAAAAA\n"
        "-----END OPENSSH PRIVATE KEY-----"
    )

    # Token only: nothing SSH-shaped is stored, and the connector is complete.
    plain = client.post(
        "/api/v1/connectors/from-template",
        headers=headers,
        json={
            "template": "gitlab",
            "name": "gitlab",
            "values": {
                "GITLAB_URL": "https://gitlab.example.com",
                "GITLAB_TOKEN": "glpat-0123456789abcdefghij",
                # The form posts every declared input, sending the ones nobody filled
                # in as empty strings. None of them may be stored: an empty value would
                # claim a name in the one-owner namespace for a feature not in use.
                "GITLAB_SSH_KEY": "",
                "GITLAB_SSH_HOST": "",
                "GITLAB_SSH_PORT": "",
                "GITLAB_SSH_KNOWN_HOSTS": "",
            },
        },
    )
    assert plain.status_code == 201, plain.text
    assert [v["key"] for v in plain.json()["secret_values"]] == ["GITLAB_TOKEN"]
    assert list(plain.json()["normal_values"]) == ["GITLAB_URL"]

    # With a key: stored as a secret beside the token, and the host and port as
    # ordinary values. A default is filled in for the port nobody typed.
    with_key = client.post(
        "/api/v1/connectors/from-template",
        headers=headers,
        json={
            "template": "github",
            "name": "github",
            "values": {
                "GH_TOKEN": "ghp_" + "a" * 36,
                "GH_SSH_KEY": key,
                "GH_SSH_HOST": "ssh.github.com",
                "GH_SSH_PORT": "443",
            },
        },
    )
    assert with_key.status_code == 201, with_key.text
    body = with_key.json()
    assert {v["key"] for v in body["secret_values"]} == {"GH_TOKEN", "GH_SSH_KEY"}
    assert body["normal_values"]["GH_SSH_HOST"] == "ssh.github.com"
    assert body["normal_values"]["GH_SSH_PORT"] == "443"

    # The key crosses to the agent and nowhere else — never back to the browser.
    assert (
        key
        not in client.get(
            f"/api/v1/connectors/{body['connector_id']}", headers=headers
        ).text
    )

    # The newlines survive storage. A key folded onto one line is not a key, and it
    # fails much later as a health check nobody can read — so this reads the stored
    # ciphertext back through the same cipher the agent channel decrypts it with.
    from app.main import store as control_plane_store

    row = MongoClient(os.environ["ZIDANE_MONGO_URI"])[
        TEST_DATABASE
    ].connectors.find_one({"_id": body["connector_id"]})
    decrypted = control_plane_store.crypto.decrypt(
        row["secret_values"]["GH_SSH_KEY"].encode()
    ).decode()
    assert decrypted == key
    assert decrypted.count("\n") == 2


def test_an_http_connector_works_with_a_token_and_without_one(client) -> None:
    """A service that needs no auth still gets a health check that means something."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "openapi@example.test", "password": "open-api-pass-1"},
        ).json()["access_token"]
    }

    def add(name: str, values: dict[str, str]) -> dict:
        response = client.post(
            "/api/v1/connectors/from-template",
            headers=headers,
            json={"template": "http-bearer", "name": name, "values": values},
        )
        assert response.status_code == 201, response.text
        return response.json()

    # No token: the auth block is pruned, so the probe still runs and still proves the
    # service answers. Leaving it in would have reported `unconfigured` forever.
    open_service = add(
        "metrics",
        {"API_BASE_URL": "http://metrics.internal:9090", "API_VERIFY_PATH": "/-/ready"},
    )
    assert open_service["secret_values"] == []
    probe = open_service["verify"]["http"]
    assert "auth" not in probe
    assert probe["url"] == "${API_BASE_URL}${API_VERIFY_PATH}"
    # Only the credential goes; everything else about the probe is untouched.
    assert probe["headers"] == {"Accept": "application/json"}
    assert probe["expect_status"] == 200

    # And plain http is allowed, because an internal service often has no TLS.
    assert (
        open_service["normal_values"]["API_BASE_URL"] == "http://metrics.internal:9090"
    )

    # With a token: the auth block stays and the check covers the credential too.
    guarded = add(
        "billing",
        {
            "API_BASE_URL": "https://api.example.com",
            "API_VERIFY_PATH": "/v1/me",
            "API_TOKEN": "sk-live-0123456789",
        },
    )
    assert guarded["verify"]["http"]["auth"] == {
        "type": "bearer",
        "token": "${API_TOKEN}",
    }
    assert guarded["secret_values"] == [{"key": "API_TOKEN", "configured": True}]

    # The base URL is still required — pruning is for credentials, not for the probe's
    # own address, and a template cannot lose that this way.
    refused = client.post(
        "/api/v1/connectors/from-template",
        headers=headers,
        json={"template": "http-bearer", "name": "nowhere", "values": {}},
    )
    assert refused.status_code == 400
    assert "API_BASE_URL" in refused.json()["detail"]["error"]["message"]


def test_a_skill_may_follow_its_category_but_its_own_setting_wins(client) -> None:
    """A category is a default for the skills that ask for one, never an override."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "cats@example.test", "password": "categories-pass-1"},
        ).json()["access_token"]
    }
    worker_ws, agent_id = register_storage_agent(client, headers, "worker")
    stranger_ws, other_id = register_storage_agent(client, headers, "stranger")

    def content_for(name: str, category: str | None) -> str:
        # The shape a real SKILL.md uses: what the skill records about itself is filed
        # under `metadata:`, one level down from its name and description.
        declared = f"name: {name}\ndescription: Does {name}.\n"
        if category:
            declared += f"\nmetadata:\n  category: {category}\n  connectors: github\n"
        return f"---\n{declared}---\n# {name}\n"

    def add(name: str, category: str | None, scope: dict) -> str:
        response = client.post(
            "/api/v1/skills",
            headers=headers,
            json={"name": name, "content": content_for(name, category), **scope},
        )
        assert response.status_code == 201, response.text
        return response.json()["skill_id"]

    def shared_with(ws, agent: str) -> set[str]:
        """The skills an account sync actually hands this agent."""
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(
                client.post, f"/api/v1/agents/{agent}/account-sync", headers=headers
            )
            command = agent_receive(ws)
            assert command["operation"] == "account.refresh"
            names = {item["name"] for item in command["skills"]}
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": command["request_id"],
                    "ok": True,
                    "result": {},
                }
            )
            assert pending.result(timeout=5).status_code == 200
        return names

    try:
        follows = add("deploy", "ops", {"visibility": "category"})
        add("rollback", "ops", {"visibility": "category"})
        # An opinion of its own, in the category that is about to be narrowed.
        add("audit", "ops", {"visibility": "all"})
        add("notes", None, {"visibility": "all"})

        # A category is not a record somebody creates: it exists because skills say
        # they are in it. `following` counts the ones a change would actually move.
        listed = client.get("/api/v1/skill-categories", headers=headers).json()["items"]
        assert listed == [
            {
                "name": "ops",
                "skills": 3,
                "following": 2,
                "visibility": "all",
                "agent_ids": [],
            }
        ]

        # Nobody has narrowed it yet, so deferring to it is as good as saying "all".
        assert shared_with(stranger_ws, other_id) == {
            "deploy",
            "rollback",
            "audit",
            "notes",
        }

        narrowed = client.put(
            "/api/v1/skill-categories/ops",
            headers=headers,
            json={"visibility": "selected", "agent_ids": [agent_id]},
        )
        assert narrowed.status_code == 200
        # The two that defer. The one with a visibility of its own is not affected and
        # is not counted, so narrowing a category nothing follows reads as the no-op
        # it is instead of looking like it worked.
        assert narrowed.json()["following"] == 2

        # The chosen agent still gets everything; the other loses only what defers.
        assert shared_with(worker_ws, agent_id) == {
            "deploy",
            "rollback",
            "audit",
            "notes",
        }
        assert shared_with(stranger_ws, other_id) == {"audit", "notes"}

        # A skill's own setting outranks the category, which is the whole point of
        # being able to set one per skill.
        client.put(
            f"/api/v1/skills/{follows}",
            headers=headers,
            json={
                "name": "deploy",
                "content": content_for("deploy", "ops"),
                "visibility": "all",
            },
        )
        assert "deploy" in shared_with(stranger_ws, other_id)
        assert (
            client.get("/api/v1/skill-categories", headers=headers).json()["items"][0][
                "following"
            ]
            == 1
        )

        # A skill cannot follow a category it is not in: refused where it is written,
        # rather than quietly reaching no agent at all.
        refused = client.post(
            "/api/v1/skills",
            headers=headers,
            json={
                "name": "orphan",
                "content": content_for("orphan", None),
                "visibility": "category",
            },
        )
        assert refused.status_code == 400
        assert refused.json()["detail"]["error"]["code"] == "skill.no_category"

        # Ticking "apply to every skill" is the bridge between the two levels: it
        # switches the holdouts to following, in the same action.
        adopted = client.put(
            "/api/v1/skill-categories/ops",
            headers=headers,
            json={
                "visibility": "selected",
                "agent_ids": [agent_id],
                "adopt_all": True,
            },
        )
        assert adopted.status_code == 200
        # `audit` stated its own visibility and `deploy` was switched back to "all"
        # earlier; both now follow, and the answer says how many it moved.
        assert adopted.json()["adopted"] == 2
        assert adopted.json()["following"] == 3
        assert shared_with(stranger_ws, other_id) == {"notes"}
        assert {
            item["name"]: item["visibility"]
            for item in client.get("/api/v1/skills", headers=headers).json()["items"]
        } == {
            "deploy": "category",
            "rollback": "category",
            "audit": "category",
            "notes": "all",
        }

        # A category written by hand at the top level counts too: being strict about
        # where it sits would only produce a skill that silently has none.
        client.post(
            "/api/v1/skills",
            headers=headers,
            json={
                "name": "hand-written",
                "content": "---\nname: hand-written\ncategory: ops\n---\n# hand\n",
                "visibility": "category",
            },
        )
        assert {
            item["name"]: item["skills"]
            for item in client.get("/api/v1/skill-categories", headers=headers).json()[
                "items"
            ]
        } == {"ops": 4}
    finally:
        worker_ws.__exit__(None, None, None)
        stranger_ws.__exit__(None, None, None)


def test_an_agents_edit_of_an_imported_skill_is_taken_back_by_the_sync(client) -> None:
    """A sync hands skills down and takes edits back up, deciding by version.

    The account used to win every time, so an edit made on an agent lived until the next
    refresh overwrote it. The agent now answers a refresh with what it has changed, and
    the server applies each one only while the row is still at the version the agent
    started from — a compare-and-set, so a console edit in between is not lost either.
    """
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "twoway@example.test", "password": "twoway-pass-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "two-way"}
    ).json()["api_key"]
    skill = client.post(
        "/api/v1/skills",
        headers=headers,
        json={"name": "Incident response", "content": "# Incident response\n"},
    ).json()
    skill_id = skill["skill_id"]
    assert skill["version"] == 1

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-two-way",
                "version": "1.0.0",
                "capacity": 1,
                "capabilities": {
                    "agent_storage": {"version": 8, "resources": ["skills"]}
                },
            }
        )
        agent_id = agent_receive(ws)["agent_id"]
        edited = f"---\nid: {skill_id}\n---\n\n# Incident response\n\nPage on-call.\n"

        with ThreadPoolExecutor(max_workers=1) as executor:
            syncing = executor.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/account-sync",
                headers=headers,
            )
            handed_down = agent_receive(ws)
            assert handed_down["operation"] == "account.refresh"
            # The version travels with the skill: it is what the agent hands back.
            assert handed_down["skills"][0]["version"] == 1
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": handed_down["request_id"],
                    "ok": True,
                    "result": {
                        "skills": {
                            "unchanged": 0,
                            "pushed": 1,
                            "push": [
                                {
                                    "source_id": skill_id,
                                    "content": edited,
                                    "base_version": 1,
                                }
                            ],
                        }
                    },
                }
            )
            # Adopting the edit moved the row, so one further refresh settles it. The
            # agent's own text comes back under the new version, which is what stops it
            # calling its own edit a local change forever.
            settling = agent_receive(ws)
            assert settling["operation"] == "account.refresh"
            assert settling["skills"][0]["version"] == 2
            assert settling["skills"][0]["content"] == edited
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": settling["request_id"],
                    "ok": True,
                    "result": {"skills": {"unchanged": 1, "pushed": 0, "push": []}},
                }
            )
            result = syncing.result(timeout=4)

        assert result.status_code == 200
        assert result.json()["adopted"] == [
            {"source_id": skill_id, "outcome": "updated", "version": 2}
        ]
        stored = client.get(f"/api/v1/skills/{skill_id}", headers=headers).json()
        assert stored["content"] == edited
        assert stored["version"] == 2

        # An edit offered against a version the row has left is refused, and the row
        # keeps what the console wrote. The agent hears the newer version in the same
        # round and marks its copy a conflict rather than either side winning silently.
        client.put(
            f"/api/v1/skills/{skill_id}",
            headers=headers,
            json={"name": "Incident response", "content": "# Rewritten here\n"},
        )
        with ThreadPoolExecutor(max_workers=1) as executor:
            stale_sync = executor.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/account-sync",
                headers=headers,
            )
            command = agent_receive(ws)
            assert command["skills"][0]["version"] == 3
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": command["request_id"],
                    "ok": True,
                    "result": {
                        "skills": {
                            "conflicts": 1,
                            "push": [
                                {
                                    "source_id": skill_id,
                                    "content": "# From a stale copy\n",
                                    "base_version": 2,
                                }
                            ],
                        }
                    },
                }
            )
            stale = stale_sync.result(timeout=4)

        # Refused, so no second round was needed and nothing was written.
        assert stale.json()["adopted"] == [
            {"source_id": skill_id, "outcome": "stale", "version": 3}
        ]
        kept = client.get(f"/api/v1/skills/{skill_id}", headers=headers).json()
        assert kept["content"].endswith("# Rewritten here\n")
        assert "From a stale copy" not in kept["content"]
        assert kept["version"] == 3


def test_an_agent_cannot_push_an_edit_to_a_skill_it_may_not_see(client) -> None:
    """Visibility governs the way up as well as the way down.

    The same rule that takes a withdrawn skill off an agent's disk decides what it may
    write back: a row it can no longer see is not one it can still edit, and a row
    belonging to somebody else does not exist as far as it is concerned.
    """
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "pushscope@example.test", "password": "pushscope-pass-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "scoped"}
    ).json()["api_key"]
    hidden = client.post(
        "/api/v1/skills",
        headers=headers,
        json={
            "name": "Hidden runbook",
            "content": "# Hidden\n",
            "visibility": "none",
        },
    ).json()
    shared = client.post(
        "/api/v1/skills",
        headers=headers,
        json={"name": "Shared runbook", "content": "# Shared\n"},
    ).json()

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-scoped",
                "version": "1.0.0",
                "capacity": 1,
                "capabilities": {
                    "agent_storage": {"version": 8, "resources": ["skills"]}
                },
            }
        )
        agent_id = agent_receive(ws)["agent_id"]
        with ThreadPoolExecutor(max_workers=1) as executor:
            syncing = executor.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/account-sync",
                headers=headers,
            )
            command = agent_receive(ws)
            assert [item["source_id"] for item in command["skills"]] == [
                shared["skill_id"]
            ]
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": command["request_id"],
                    "ok": True,
                    "result": {
                        "skills": {
                            "push": [
                                {
                                    "source_id": hidden["skill_id"],
                                    "content": "# Taken over\n",
                                    "base_version": 1,
                                },
                                {
                                    "source_id": "no-such-skill",
                                    "content": "# Invented\n",
                                    "base_version": 1,
                                },
                            ]
                        }
                    },
                }
            )
            result = syncing.result(timeout=4)

    assert result.json()["adopted"] == [
        {"source_id": hidden["skill_id"], "outcome": "unknown"},
        {"source_id": "no-such-skill", "outcome": "unknown"},
    ]
    untouched = client.get(
        f"/api/v1/skills/{hidden['skill_id']}", headers=headers
    ).json()
    # Stamped with its own id on creation, but otherwise exactly as it was written.
    assert untouched["content"].endswith("# Hidden\n")
    assert "Taken over" not in untouched["content"]
    assert untouched["version"] == 1


def test_a_prompt_the_provider_refused_is_reported_in_the_conversation(client) -> None:
    """A failed reply is an event in the thread, not silence.

    A reply is recorded only when there is one, so a model provider rate-limiting the
    agent used to look exactly like an agent that stopped answering — in a chat window
    with nothing to distinguish the two. The agent names what refused it and the control
    plane writes that where the reply would have gone, as an event rather than as speech.
    """
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "refused@example.test", "password": "refused-pass-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "refused"}
    ).json()["api_key"]

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-refused",
                "version": "1.0.0",
                "capacity": 1,
                "capabilities": {},
            }
        )
        agent_receive(ws)
        agent_id = client.get("/api/v1/agents", headers=headers).json()["items"][0][
            "agent_id"
        ]
        topic = client.post(
            f"/api/v1/agents/{agent_id}/topics",
            headers=headers,
            json={"text": "summarise yesterday's incident"},
        ).json()
        prompt = agent_receive_type(ws, "PROMPT")

        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": prompt["delivery_id"],
                "conversation_id": topic["thread_id"],
                "status": "error",
                "reason": "rate_limit",
                "error": "429 Too Many Requests: too many requests",
                "retry_after_seconds": 30,
            }
        )
        for _ in range(40):
            inside = client.get(
                f"/api/v1/threads/{topic['thread_id']}/messages", headers=headers
            ).json()
            if inside["items"]:
                break
            time.sleep(0.05)

        [event] = inside["items"]
        # An event, so the console draws it as one instead of as something the agent said.
        assert event["kind"] == "prompt_failed"
        assert event["outcome"] == "error"
        assert event["subject"] == "rate_limit"
        assert event["text"].startswith(
            "The model provider is rate-limiting this agent."
        )
        # Whether waiting helps, how long the provider asked for, and its own words.
        assert "Waiting and asking again" in event["text"]
        assert "30 seconds" in event["text"]
        assert "429 Too Many Requests" in event["text"]

        # A cancelled prompt is not a failure: somebody stopped it on purpose.
        second = client.post(
            f"/api/v1/threads/{topic['thread_id']}/messages",
            headers=headers,
            json={"text": "try again"},
        )
        assert second.status_code == 202
        follow_up = agent_receive_type(ws, "PROMPT")
        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": follow_up["delivery_id"],
                "conversation_id": topic["thread_id"],
                "status": "cancelled",
            }
        )
        time.sleep(0.3)
        kinds = [
            item.get("kind")
            for item in client.get(
                f"/api/v1/threads/{topic['thread_id']}/messages", headers=headers
            ).json()["items"]
        ]
        assert kinds.count("prompt_failed") == 1


def test_a_provider_refusal_is_a_fact_about_the_agent_not_only_the_thread(
    client,
) -> None:
    """The conversation says why there was no reply; every other view says Online.

    A rate-limited agent looked identical to a working one in the rail, the chat
    header and the fleet table — the places somebody is about to ask it something. The
    last refusal is kept on the agent so those views can stop claiming otherwise, and
    a completed prompt is what takes it back down.
    """
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "blocked@example.test", "password": "blocked-pass-1"},
        ).json()["access_token"]
    }
    key = client.post("/api/v1/agent-keys", headers=headers, json={"name": "k"}).json()[
        "api_key"
    ]

    def agent_row() -> dict:
        return client.get("/api/v1/agents", headers=headers).json()["items"][0]

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-blocked",
                "version": "1.0.0",
                "capacity": 1,
                "capabilities": {},
            }
        )
        agent_receive(ws)
        agent_id = agent_row()["agent_id"]
        assert agent_row()["llm_block"] is None

        def ask(text: str) -> dict:
            topic = client.post(
                f"/api/v1/agents/{agent_id}/topics",
                headers=headers,
                json={"text": text},
            ).json()
            return {**agent_receive_type(ws, "PROMPT"), "thread_id": topic["thread_id"]}

        # Out of quota: no wait to count down to, because waiting is not the answer.
        prompt = ask("run the report")
        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": prompt["delivery_id"],
                "conversation_id": prompt["thread_id"],
                "status": "error",
                "reason": "quota",
                "error": "402 insufficient_quota",
            }
        )
        block = {}
        for _ in range(40):
            block = agent_row()["llm_block"] or {}
            if block:
                break
            time.sleep(0.05)
        assert block["reason"] == "quota"
        assert block["until"] is None
        assert "insufficient_quota" in block["detail"]
        assert block["since"] > 0

        # A rate limit with a stated wait carries the moment it lapses, so the console
        # can count down and the server can stop reporting it on its own.
        prompt = ask("try again")
        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": prompt["delivery_id"],
                "conversation_id": prompt["thread_id"],
                "status": "error",
                "reason": "rate_limit",
                "error": "429 slow down",
                "retry_after_seconds": 900,
            }
        )
        for _ in range(40):
            block = agent_row()["llm_block"] or {}
            if block.get("reason") == "rate_limit":
                break
            time.sleep(0.05)
        assert block["reason"] == "rate_limit"
        assert block["until"] > block["since"]

        # One prompt that failed for its own reasons is not a model that cannot answer,
        # so a plain error neither raises a refusal nor clears the standing one.
        prompt = ask("and again")
        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": prompt["delivery_id"],
                "conversation_id": prompt["thread_id"],
                "status": "error",
                "reason": "error",
                "error": "the tool exploded",
            }
        )
        time.sleep(0.3)
        assert (agent_row()["llm_block"] or {})["reason"] == "rate_limit"

        # Being served again is the only proof, and it is what ends it.
        prompt = ask("one more")
        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": prompt["delivery_id"],
                "conversation_id": prompt["thread_id"],
                "status": "completed",
                "final_text": "done",
            }
        )
        for _ in range(40):
            if agent_row()["llm_block"] is None:
                break
            time.sleep(0.05)
        assert agent_row()["llm_block"] is None


def test_an_agent_reports_where_it_runs_and_the_server_says_when_it_is_behind(
    client,
) -> None:
    """Out of date is a fact about a release, and upgrading happens on a host.

    The console had the agent's version and nothing to compare it against, so an agent
    three releases old looked exactly like a current one. The server is told the newest
    release rather than going to find it — it schedules nothing and calls nobody — and
    the comparison is made once, here, instead of in each view that shows an agent.
    """
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "stale@example.test", "password": "stale-pass-1"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "stale"}
    ).json()["api_key"]

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "worker-stale",
                "version": "0.1.0",
                "capacity": 1,
                "hostname": "build-box-7",
                "platform": "linux",
                "arch": "arm64",
                "capabilities": {},
            }
        )
        agent_receive(ws)
        agent = client.get("/api/v1/agents", headers=headers).json()["items"][0]

    assert agent["agent_version"] == "0.1.0"
    assert agent["update_available"] is True
    assert agent["latest_version"] == main.LATEST_AGENT_VERSION
    # Which host to run the upgrade on is half of knowing an agent is out of date. The
    # agent has always said this on REGISTER; it was simply never kept.
    assert agent["hostname"] == "build-box-7"
    assert agent["platform"] == "linux"
    assert agent["arch"] == "arm64"

    # An agent on the current release is not nagged.
    current = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "current"}
    ).json()["api_key"]
    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": current,
                "name": "worker-current",
                "version": main.LATEST_AGENT_VERSION,
                "capacity": 1,
                "capabilities": {},
            }
        )
        agent_receive(ws)
        rows = {
            item["name"]: item
            for item in client.get("/api/v1/agents", headers=headers).json()["items"]
        }
    assert rows["worker-current"]["update_available"] is False
    assert rows["worker-stale"]["update_available"] is True


def test_a_removed_agent_is_disconnected_and_cannot_register_itself_back(
    client,
) -> None:
    """Deleting the row alone let the running agent re-register with its key at once."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "remove@example.test", "password": "remove-password-1"},
        ).json()["access_token"]
    }

    def new_key(name):
        return client.post(
            "/api/v1/agent-keys", headers=headers, json={"name": name}
        ).json()["api_key"]

    def register(ws, key, name):
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": name,
                "version": "1.0.0",
                "capacity": 1,
            }
        )
        return agent_receive(ws)

    key = new_key("removable")
    with client.websocket_connect("/ws/agent") as ws:
        agent_id = register(ws, key, "worker-removed")["agent_id"]
        ws.send_json(
            {
                "type": "TASK_REPORT",
                "task_id": "t",
                "name": "Nightly",
                "conversation_id": "cron-t-00000001",
                "status": "success",
                "prompt": "p",
                "output": "o",
            }
        )
        agent_receive_type(ws, "TASK_REPORT_ACK")

        removed = client.delete(f"/api/v1/agents/{agent_id}", headers=headers)
        assert removed.status_code == 200
        # The running agent is told, so it stops instead of reconnecting forever.
        told = agent_receive_type(ws, "ERROR")
        assert told["code"] == "agent.removed"

    assert client.get(f"/api/v1/agents/{agent_id}", headers=headers).status_code == 404
    assert (
        client.get(
            "/api/v1/threads/cron-t-00000001/messages", headers=headers
        ).status_code
        == 404
    )
    database = MongoClient(os.environ["ZIDANE_MONGO_URI"])[TEST_DATABASE]
    assert database.messages.count_documents({"agent_id": agent_id}) == 0
    assert database.agent_sessions.count_documents({"agent_id": agent_id}) == 0

    # What the process does next: its session is gone, so it falls back to its key.
    with client.websocket_connect("/ws/agent") as ws:
        refused = register(ws, key, "worker-removed")
        assert refused["type"] == "ERROR"
        assert refused["code"] == "agent.removed"
    assert client.get("/api/v1/agents", headers=headers).json()["items"] == []

    # The key is not revoked — another agent may share it — and a new key adds it back.
    with client.websocket_connect("/ws/agent") as ws:
        assert register(ws, key, "worker-other")["type"] == "REGISTERED"
    with client.websocket_connect("/ws/agent") as ws:
        back = register(ws, new_key("again"), "worker-removed")
        assert back["type"] == "REGISTERED"
        assert back["agent_id"] != agent_id

    # Removed while its session had already expired: the key is unknown, so the name
    # is matched with any key made before the removal — and not with one made after.
    with client.websocket_connect("/ws/agent") as ws:
        stale_key = new_key("stale")
        stale_id = register(ws, stale_key, "worker-stale")["agent_id"]
    database.agent_sessions.delete_many({"agent_id": stale_id})
    assert (
        client.delete(f"/api/v1/agents/{stale_id}", headers=headers).status_code == 200
    )
    with client.websocket_connect("/ws/agent") as ws:
        assert register(ws, stale_key, "worker-stale")["code"] == "agent.removed"
    with client.websocket_connect("/ws/agent") as ws:
        assert register(ws, new_key("fresh"), "worker-stale")["type"] == "REGISTERED"
