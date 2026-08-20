from __future__ import annotations

import asyncio
import base64
import gzip
import hashlib
import io
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlsplit

from fastapi.testclient import TestClient
from pymongo import MongoClient

from app.main import ControlPlane
from app.storage import MongoStore
from tests.conftest import TEST_DATABASE


class FakeWebSocket:
    def __init__(self) -> None:
        self.messages: asyncio.Queue[dict] = asyncio.Queue()

    async def send_json(self, message: dict) -> None:
        await self.messages.put(message)

    async def close(self, **_kwargs) -> None:
        return None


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
        json={"name": "runtime", "values": {"LOG_LEVEL": "info"}},
    )
    assert config.status_code == 201
    secret = client.post(
        "/api/v1/secrets",
        headers=headers,
        json={
            "name": "MODEL_TOKEN",
            "values": {"api_key": "never-return-this", "org_id": "org-42"},
        },
    )
    assert secret.status_code == 201
    assert secret.json()["keys"] == ["api_key", "org_id"]
    assert secret.json()["visibility"] == "all"
    listed_secrets = client.get("/api/v1/secrets", headers=headers).json()["items"]
    assert listed_secrets[0]["entry_count"] == 2
    assert "never-return-this" not in json.dumps(listed_secrets)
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
                            "secrets",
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
        registered = ws.receive_json()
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
            second_agent_id = second_ws.receive_json()["agent_id"]

        agents = client.get("/api/v1/agents", headers=headers).json()["items"]
        assert agents[0]["agent_id"] == agent_id
        assert agents[0]["capabilities"]["pi"] is True
        assert len(agents[0]["capabilities"]["model_catalog"]) == 2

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
        info_state = ws.receive_json()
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
                "secret_id": secret.json()["secret_id"],
                "secret_key": "api_key",
            },
        )
        assert auth_started.status_code == 202
        auth_flow_id = auth_started.json()["flow_id"]
        auth_command = ws.receive_json()
        assert auth_command["type"] == "LLM_AUTH_START"
        assert auth_command["flow_id"] == auth_flow_id
        assert auth_command["credential"] == "never-return-this"
        assert "credential" not in auth_started.text
        overlapping_auth = client.post(
            f"/api/v1/agents/{agent_id}/llm-auth",
            headers=headers,
            json={
                "provider": "openai",
                "auth_method": "api_key",
                "secret_id": secret.json()["secret_id"],
                "secret_key": "api_key",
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
        assert ws.receive_json()["type"] == "LLM_AUTH_START"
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
        auth_input = ws.receive_json()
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
                    "secret_name": "OPENAI",
                    "secret_key": "api_key",
                    "thinking_level": "high",
                },
            )
            create_request = ws.receive_json()
            assert create_request["type"] == "AGENT_DATA"
            assert create_request["operation"] == "llm.create"
            # The credential is named, never carried.
            assert create_request["secret_name"] == "OPENAI"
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
                            "secret_name": "OPENAI",
                            "secret_key": "api_key",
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
            select_request = ws.receive_json()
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
                    "secret_name": "ABSENT",
                },
            )
            refuse_request = ws.receive_json()
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": refuse_request["request_id"],
                    "ok": False,
                    "error": "this agent has no secret named ABSENT",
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
        prompt_message = ws.receive_json()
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
            ws.receive_json()["conversation_id"] == prompted.json()["conversation_id"]
        )
        assert (
            client.get(f"/api/v1/agents/{agent_id}", headers=headers).json()[
                "chat_conversation_id"
            ]
            == prompted.json()["conversation_id"]
        )

        reset = client.post(f"/api/v1/agents/{agent_id}/chat/reset", headers=headers)
        assert reset.status_code == 200
        assert reset.json()["conversation_id"] != prompted.json()["conversation_id"]
        after_reset = client.post(
            f"/api/v1/agents/{agent_id}/prompts",
            headers=headers,
            json={"text": "fresh start"},
        )
        assert after_reset.json()["conversation_id"] == reset.json()["conversation_id"]
        assert ws.receive_json()["conversation_id"] == reset.json()["conversation_id"]

        source = client.post(
            f"/api/v1/agents/{agent_id}/knowledge-sources",
            headers=headers,
            json={
                "name": "Engineering handbook",
                "kind": "http",
                "url": "https://kb.example.test/handbook.md",
                "secret_id": secret.json()["secret_id"],
                "secret_key": "api_key",
                "refresh_minutes": 60,
            },
        )
        assert source.status_code == 201
        assert source.json()["credential_configured"] is True
        assert "secret_id" not in source.json()
        source_id = source.json()["source_id"]
        assert (
            client.get(
                f"/api/v1/agents/{second_agent_id}/knowledge-sources",
                headers=headers,
            ).json()["items"]
            == []
        )
        syncing = client.post(
            f"/api/v1/agents/{agent_id}/knowledge-sources/{source_id}/sync",
            headers=headers,
        )
        assert syncing.status_code == 202
        source_state = ws.receive_json()
        assert source_state["type"] == "APPLY_KNOWLEDGE_SOURCE"
        assert source_state["credential"] == "never-return-this"
        ws.send_json(
            {
                "type": "KNOWLEDGE_SYNCED",
                "source_id": source_id,
                "document_count": 7,
                "chunk_count": 22,
            }
        )
        for _ in range(20):
            sources = client.get(
                f"/api/v1/agents/{agent_id}/knowledge-sources", headers=headers
            ).json()
            if sources["items"][0]["status"] == "ready":
                break
            time.sleep(0.05)
        assert sources["items"][0]["document_count"] == 7

        exported = client.post(f"/api/v1/agents/{agent_id}/export", headers=headers)
        assert exported.status_code == 202
        export_command = ws.receive_json()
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
        import_command = ws.receive_json()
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
            memory_request = ws.receive_json()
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
            memory_query = ws.receive_json()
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
            memory_delete = ws.receive_json()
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
            skill_list_request = ws.receive_json()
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
            skill_create_request = ws.receive_json()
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
            skill_get_request = ws.receive_json()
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

            importing_config = executor.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/config-maps/import",
                headers=headers,
                json={"ids": [config.json()["config_map_id"]]},
            )
            config_import_request = ws.receive_json()
            assert config_import_request["operation"] == "config.import"
            assert config_import_request["items"] == [
                {
                    "source_id": config.json()["config_map_id"],
                    "name": "runtime",
                    "values": {"LOG_LEVEL": "info"},
                }
            ]
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": config_import_request["request_id"],
                    "ok": True,
                    "result": {
                        "items": [
                            {
                                "config_id": "local-config-1",
                                "name": "runtime",
                                "values": {"LOG_LEVEL": "info"},
                                "source": {
                                    "scope": "account",
                                    "id": config.json()["config_map_id"],
                                },
                            }
                        ]
                    },
                }
            )
            assert importing_config.result(timeout=2).status_code == 200

            getting_config = executor.submit(
                client.get,
                f"/api/v1/agents/{agent_id}/config-maps/local-config-1",
                headers=headers,
            )
            config_get_request = ws.receive_json()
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

            importing_secret = executor.submit(
                client.post,
                f"/api/v1/agents/{agent_id}/secrets/import",
                headers=headers,
                json={"ids": [secret.json()["secret_id"]]},
            )
            secret_import_request = ws.receive_json()
            assert secret_import_request["operation"] == "secret.import"
            assert secret_import_request["items"][0]["values"] == {
                "api_key": "never-return-this",
                "org_id": "org-42",
            }
            ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": secret_import_request["request_id"],
                    "ok": True,
                    "result": {
                        "items": [
                            {
                                "secret_id": "local-secret-1",
                                "name": "MODEL_TOKEN",
                                "source": {
                                    "scope": "account",
                                    "id": secret.json()["secret_id"],
                                },
                            }
                        ]
                    },
                }
            )
            imported_secret_response = importing_secret.result(timeout=2)
            assert imported_secret_response.status_code == 200
            assert "never-return-this" not in imported_secret_response.text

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
            first_prompt = ws.receive_json()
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
                "secret_ids": [secret.json()["secret_id"]],
            },
        )
        assert synced.status_code == 202
        applied = ws.receive_json()
        assert applied["type"] == "APPLY_STATE"
        assert applied["config"] == {"LOG_LEVEL": "info"}
        assert applied["secrets"] == {
            "MODEL_TOKEN": {
                "api_key": "never-return-this",
                "org_id": "org-42",
            }
        }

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
        reconnected = ws.receive_json()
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
        rejected = ws.receive_json()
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
        assert ws.receive_json()["type"] == "REGISTERED"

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

    database = MongoClient("mongodb://127.0.0.1:17017")[TEST_DATABASE]
    assert database.users.count_documents({}) == 2
    assert database.rooms.count_documents({"is_default": True}) == 2
    assert database.tokens.find_one({"_id": token}) is None
    assert database.tokens.find_one({"_id": hashlib.sha256(token.encode()).hexdigest()})
    assert database.agents.find_one({"_id": agent_id})["name"] == "worker-primary"
    assert database.agent_sessions.count_documents({"agent_id": agent_id}) == 1
    stored_secret = database.secrets.find_one({"name": "MODEL_TOKEN"})
    assert sorted(stored_secret["entries"]) == ["api_key", "org_id"]
    assert "never-return-this" not in json.dumps(stored_secret["entries"])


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
    return ws, ws.receive_json()["agent_id"]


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
                "values": {"LOG_LEVEL": "debug"},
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
        assert skill.json()["size_bytes"] == len("# Restricted runbook\n")
        listed_skills = client.get("/api/v1/skills", headers=headers).json()["items"]
        assert listed_skills[0]["visibility"] == "selected"
        assert "content" not in listed_skills[0]
        assert (
            client.get(
                f"/api/v1/skills/{skill.json()['skill_id']}", headers=headers
            ).json()["content"]
            == "# Restricted runbook\n"
        )
        duplicate = client.post(
            "/api/v1/skills",
            headers=headers,
            json={"name": "Restricted runbook", "content": "# Another\n"},
        )
        assert duplicate.status_code == 409
        assert duplicate.json()["detail"]["error"]["code"] == "skill.duplicate_name"

        secret = client.post(
            "/api/v1/secrets",
            headers=headers,
            json={
                "name": "RESTRICTED_TOKEN",
                "values": {"api_key": "granted-agents-only"},
                "visibility": "selected",
                "agent_ids": [granted_id],
            },
        )
        assert secret.status_code == 201

        # An agent outside the list can neither import nor be handed the value.
        for path, body in (
            ("skills/import", {"ids": [skill.json()["skill_id"]]}),
            ("config-maps/import", {"ids": [config.json()["config_map_id"]]}),
            ("secrets/import", {"ids": [secret.json()["secret_id"]]}),
        ):
            refused = client.post(
                f"/api/v1/agents/{denied_id}/{path}", headers=headers, json=body
            )
            assert refused.status_code == 403
            assert refused.json()["detail"]["error"]["code"].endswith("not_visible")
            assert "granted-agents-only" not in refused.text
        refused_sync = client.post(
            f"/api/v1/agents/{denied_id}/sync",
            headers=headers,
            json={"secret_ids": [secret.json()["secret_id"]]},
        )
        assert refused_sync.status_code == 403
        # A permitted agent is sent the current values, in one refresh command.
        with ThreadPoolExecutor(max_workers=1) as executor:
            resync = executor.submit(
                client.post,
                f"/api/v1/agents/{granted_id}/account-sync",
                headers=headers,
            )
            command = granted_ws.receive_json()
            assert command["operation"] == "account.refresh"
            assert command["skills"][0]["content"] == "# Restricted runbook\n"
            assert command["configs"][0]["values"] == {"LOG_LEVEL": "debug"}
            assert command["secrets"][0]["values"] == {"api_key": "granted-agents-only"}
            granted_ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": command["request_id"],
                    "ok": True,
                    "result": {
                        "skills": {"updated": 1},
                        "configs": {"updated": 1},
                        "secrets": {"updated": 1},
                    },
                }
            )
            result = resync.result(timeout=2)
            assert result.status_code == 200
            assert "granted-agents-only" not in result.text

            # Revoking visibility leaves nothing for the agent to refresh from.
            assert (
                client.put(
                    f"/api/v1/secrets/{secret.json()['secret_id']}",
                    headers=headers,
                    json={
                        "name": "RESTRICTED_TOKEN",
                        "values": {"api_key": "granted-agents-only"},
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
            revoked_command = granted_ws.receive_json()
            assert revoked_command["secrets"] == []
            assert len(revoked_command["skills"]) == 1
            assert (
                revoked_command["configs"][0]["source_id"]
                == (config.json()["config_map_id"])
            )
            granted_ws.send_json(
                {
                    "type": "AGENT_DATA_RESULT",
                    "request_id": revoked_command["request_id"],
                    "ok": True,
                    "result": {"secrets": {"removed": 1}},
                }
            )
            assert revoked.result(timeout=2).status_code == 200
    finally:
        granted_ws.__exit__(None, None, None)
        denied_ws.__exit__(None, None, None)


def test_editing_a_secret_keeps_the_values_it_does_not_rewrite(client) -> None:
    """A null value carries the stored entry forward; values are never readable."""
    from app.main import store

    database = MongoClient(os.environ["ZIDANE_MONGO_URI"])[TEST_DATABASE]
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "keeper@example.test", "password": "keeper-password-123"},
        ).json()["access_token"]
    }

    created = client.post(
        "/api/v1/secrets",
        headers=headers,
        json={
            "name": "provider",
            "values": {"api_key": "keep-me", "org_id": "org-1", "drop_me": "stale"},
        },
    )
    assert created.status_code == 201
    secret_id = created.json()["secret_id"]
    original = database.secrets.find_one({"_id": secret_id})["entries"]

    # Rename and re-scope while replacing one value, keeping one, and dropping one.
    edited = client.put(
        f"/api/v1/secrets/{secret_id}",
        headers=headers,
        json={
            "name": "provider-renamed",
            "values": {"api_key": None, "org_id": "org-2"},
            "visibility": "none",
        },
    )
    assert edited.status_code == 200
    assert edited.json()["keys"] == ["api_key", "org_id"]
    assert edited.json()["visibility"] == "none"

    entries = database.secrets.find_one({"_id": secret_id})["entries"]
    assert entries["api_key"] == original["api_key"]
    assert store.crypto.decrypt(entries["api_key"].encode()).decode() == "keep-me"
    assert store.crypto.decrypt(entries["org_id"].encode()).decode() == "org-2"
    assert "drop_me" not in entries
    assert "keep-me" not in json.dumps(
        client.get("/api/v1/secrets", headers=headers).json()
    )

    # There is nothing to carry forward for a key the secret does not already hold.
    for body, expected in (
        ({"name": "provider-renamed", "values": {"api_key": None, "new": None}}, "put"),
        ({"name": "fresh", "values": {"api_key": None}}, "post"),
    ):
        response = (
            client.put(f"/api/v1/secrets/{secret_id}", headers=headers, json=body)
            if expected == "put"
            else client.post("/api/v1/secrets", headers=headers, json=body)
        )
        assert response.status_code == 400
        assert response.json()["detail"]["error"]["code"] == "secret.unknown_key"


def test_account_archive_round_trips_and_merges_without_deleting(client) -> None:
    """Export/import moves account resources; import adds and overwrites, never deletes."""
    import base64 as b64
    import tarfile as tf

    from app.main import store

    database = MongoClient(os.environ["ZIDANE_MONGO_URI"])[TEST_DATABASE]

    def account(email: str) -> dict[str, str]:
        return {
            "Authorization": "Bearer "
            + client.post(
                "/api/v1/auth/signup",
                json={"email": email, "password": "archive-password-123"},
            ).json()["access_token"]
        }

    source = account("archive-source@example.test")
    source_id = client.get("/api/v1/users/me", headers=source).json()["user_id"]
    # A bare agent row is enough: scope validation only checks existence and ownership.
    database.agents.insert_one(
        {"_id": "archive-agent", "user_id": source_id, "name": "worker-a"}
    )

    client.post(
        "/api/v1/skills",
        headers=source,
        json={"name": "triage", "content": "# Triage\nSteps.", "visibility": "all"},
    )
    client.post(
        "/api/v1/config-maps",
        headers=source,
        json={
            "name": "runtime",
            "values": {"LOG_LEVEL": "debug"},
            "visibility": "none",
        },
    )
    client.post(
        "/api/v1/secrets",
        headers=source,
        json={
            "name": "MODEL_TOKEN",
            "values": {"api_key": "archived-secret-value"},
            "visibility": "selected",
            "agent_ids": ["archive-agent"],
        },
    )

    exported = client.post(
        "/api/v1/account-export",
        headers=source,
        json={"passphrase": "correct passphrase"},
    )
    assert exported.status_code == 200
    assert exported.headers["content-type"] == "application/gzip"
    assert ".tar.gz" in exported.headers["content-disposition"]
    raw = exported.content
    # The credential must not be legible anywhere in the archive.
    assert b"archived-secret-value" not in gzip.decompress(raw)
    with tf.open(fileobj=io.BytesIO(raw), mode="r:gz") as archive:
        names = archive.getnames()
    # The manifest is written first so a reader can plan before extracting.
    assert names[0] == "manifest.json"
    assert any(name.startswith("secrets/") for name in names)

    encoded = b64.b64encode(raw).decode()
    wrong = client.post(
        "/api/v1/account-imports",
        headers=source,
        json={"archive_base64": encoded, "passphrase": "not it", "mode": "inspect"},
    )
    assert wrong.status_code == 400
    assert wrong.json()["detail"]["error"]["code"] == "archive.wrong_passphrase"

    # --- restoring into a second account ---
    target = account("archive-target@example.test")
    target_id = client.get("/api/v1/users/me", headers=target).json()["user_id"]
    client.post(
        "/api/v1/skills",
        headers=target,
        json={"name": "local-only", "content": "# Keep me", "visibility": "all"},
    )
    body = {"archive_base64": encoded, "passphrase": "correct passphrase"}
    plan = client.post(
        "/api/v1/account-imports", headers=target, json={**body, "mode": "inspect"}
    ).json()
    assert plan["secrets_encrypted"] is True
    assert {item["status"] for item in plan["items"]} == {"new"}
    assert plan["counts"]["secrets"] == {"new": 1, "conflict": 0}
    # Inspecting changes nothing.
    assert database.skills.count_documents({"user_id": target_id}) == 1

    applied = client.post(
        "/api/v1/account-imports", headers=target, json={**body, "mode": "apply"}
    ).json()
    assert applied["counts"]["skills"] == {"created": 1, "updated": 0, "skipped": 0}
    restored = database.secrets.find_one({"user_id": target_id, "name": "MODEL_TOKEN"})
    assert (
        store.crypto.decrypt(restored["entries"]["api_key"].encode()).decode()
        == "archived-secret-value"
    )
    # worker-a does not exist here, so a selected list narrows rather than widening.
    assert restored["visibility"] == "none"
    assert restored["agent_ids"] == []
    assert [
        item["unknown_agents"] for item in applied["items"] if item["kind"] == "secrets"
    ] == [["worker-a"]]
    # A merge never deletes what the archive omits.
    assert database.skills.find_one({"user_id": target_id, "name": "local-only"})

    # --- a conflict is skipped unless the caller resolves it ---
    edited = database.skills.find_one({"user_id": target_id, "name": "triage"})
    client.put(
        f"/api/v1/skills/{edited['_id']}",
        headers=target,
        json={"name": "triage", "content": "# Edited locally", "visibility": "all"},
    )
    second = client.post(
        "/api/v1/account-imports", headers=target, json={**body, "mode": "apply"}
    ).json()
    assert second["counts"]["skills"] == {"created": 0, "updated": 0, "skipped": 1}
    assert (
        database.skills.find_one({"_id": edited["_id"]})["content"]
        == "# Edited locally"
    )

    resolved = client.post(
        "/api/v1/account-imports",
        headers=target,
        json={**body, "mode": "apply", "resolutions": {"skills:triage": "overwrite"}},
    ).json()
    assert resolved["counts"]["skills"] == {"created": 0, "updated": 1, "skipped": 0}
    assert (
        database.skills.find_one({"_id": edited["_id"]})["content"]
        == "# Triage\nSteps."
    )
    # Restoring into the account that owns worker-a keeps the selected visibility.
    back = client.post(
        "/api/v1/account-imports",
        headers=source,
        json={
            **body,
            "mode": "apply",
            "resolutions": {"secrets:MODEL_TOKEN": "overwrite"},
        },
    ).json()
    assert back["counts"]["secrets"] == {"created": 0, "updated": 1, "skipped": 0}
    original = database.secrets.find_one({"user_id": source_id, "name": "MODEL_TOKEN"})
    assert original["visibility"] == "selected"
    assert original["agent_ids"] == ["archive-agent"]
