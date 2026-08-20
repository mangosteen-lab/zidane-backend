from __future__ import annotations

import asyncio
import base64
import hashlib
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlsplit

from fastapi.testclient import TestClient
from pymongo import MongoClient

from app.main import ControlPlane, app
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


def test_mongo_persistence_and_agent_websocket() -> None:
    with TestClient(app) as client:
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
        second_headers = {
            "Authorization": f"Bearer {second_signup.json()['access_token']}"
        }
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
            json={"name": "MODEL_TOKEN", "value": "never-return-this"},
        )
        assert secret.status_code == 201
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
                            "version": 1,
                            "resources": ["skills", "config_maps", "secrets"],
                        },
                        "model_catalog": [
                            {
                                "id": "openai",
                                "name": "OpenAI",
                                "auth": [
                                    {"type": "api_key", "name": "OpenAI API key"}
                                ],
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
                logs = client.get(
                    f"/api/v1/agents/{agent_id}/logs", headers=headers
                ).json()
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
                },
            )
            assert overlapping_auth.status_code == 409
            assert (
                overlapping_auth.json()["detail"]["error"]["code"]
                == "llm.auth_in_progress"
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

            profile = client.post(
                f"/api/v1/agents/{agent_id}/llm-profiles",
                headers=headers,
                json={
                    "name": "OpenAI primary",
                    "provider": "openai",
                    "model": "gpt-5",
                    "secret_id": secret.json()["secret_id"],
                    "thinking_level": "high",
                },
            )
            assert profile.status_code == 201
            assert profile.json()["credential_configured"] is True
            assert "secret_id" not in profile.json()
            profile_id = profile.json()["profile_id"]
            assert (
                client.get(
                    f"/api/v1/agents/{second_agent_id}/llm-profiles",
                    headers=headers,
                ).json()["items"]
                == []
            )
            assert (
                client.put(
                    f"/api/v1/agents/{second_agent_id}/llm-profile/{profile_id}",
                    headers=headers,
                ).status_code
                == 404
            )
            assigned = client.put(
                f"/api/v1/agents/{agent_id}/llm-profile/{profile_id}",
                headers=headers,
            )
            assert assigned.status_code == 202
            llm_state = ws.receive_json()
            assert llm_state["type"] == "APPLY_LLM_PROFILE"
            assert llm_state["credential"] == "never-return-this"
            ws.send_json(
                {
                    "type": "LLM_PROFILE_APPLIED",
                    "revision": llm_state["revision"],
                    "profile_id": profile_id,
                }
            )

            prompted = client.post(
                f"/api/v1/agents/{agent_id}/prompts",
                headers=headers,
                json={"text": "say hello"},
            )
            assert prompted.status_code == 202
            prompt_message = ws.receive_json()
            assert prompt_message["type"] == "PROMPT"
            assert prompt_message["profile"]["provider"] == "openai"
            assert prompt_message["profile"]["model"] == "gpt-5"
            assert "credential" not in prompt_message["profile"]

            source = client.post(
                f"/api/v1/agents/{agent_id}/knowledge-sources",
                headers=headers,
                json={
                    "name": "Engineering handbook",
                    "kind": "http",
                    "url": "https://kb.example.test/handbook.md",
                    "secret_id": secret.json()["secret_id"],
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
                assert secret_import_request["items"][0]["value"] == "never-return-this"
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
                    for room in client.get("/api/v1/rooms", headers=headers).json()[
                        "items"
                    ]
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

        assert (
            client.get("/api/v1/agents", headers=second_headers).json()["items"] == []
        )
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
    assert "never-return-this" not in stored_secret["ciphertext"]
