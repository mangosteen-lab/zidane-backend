from __future__ import annotations

import asyncio
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, PropertyMock

import discord

from app import main
from app.discord_bridge import DiscordBridge, discord_chunks
from tests.test_control_plane import agent_receive_type


async def idle_gateway(self):
    await asyncio.Event().wait()


def test_discord_chunks_preserve_unicode_and_the_full_reply():
    text = "a" * 1999 + "🐈" * 1001 + "end"
    chunks = list(discord_chunks(text))
    assert "".join(chunks) == text
    assert all(len(chunk.encode("utf-16-le")) <= 4000 for chunk in chunks)


def test_discord_dm_uses_an_owned_chat_thread_and_relays_its_replies(
    client, monkeypatch
):
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "discord@example.test", "password": "discord-test-password"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "discord"}
    ).json()["api_key"]
    monkeypatch.setattr(
        DiscordBridge, "user", PropertyMock(return_value=SimpleNamespace(id=41))
    )
    monkeypatch.setattr(DiscordBridge, "serve", idle_gateway)
    monkeypatch.setattr(
        main, "verify_discord_bot", AsyncMock(return_value=("41", "Chat bot"))
    )
    dm = SimpleNamespace(id=42, type=discord.ChannelType.private, send=AsyncMock())

    def incoming(message_id, content, *, sender=43, bot=False, channel=dm):
        return SimpleNamespace(
            author=SimpleNamespace(id=sender, bot=bot),
            channel=channel,
            content=content,
            id=message_id,
        )

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "discord-agent",
                "version": "1.0.0",
                "capacity": 2,
            }
        )
        agent_receive_type(ws, "REGISTERED")
        agent_id = client.get("/api/v1/agents", headers=headers).json()["items"][0][
            "agent_id"
        ]
        path = f"/api/v1/agents/{agent_id}/discord"
        assert (
            client.put(
                path,
                headers=headers,
                json={"bot_token": "test.token", "discord_user_id": "43"},
            ).status_code
            == 200
        )
        agent = client.portal.call(main.store.find_one, "agents", {"id": agent_id})
        assert (
            "discord_binding"
            not in client.get(f"/api/v1/agents/{agent_id}", headers=headers).json()
        )
        assert (
            "discord_binding"
            not in client.get("/api/v1/agents", headers=headers).json()["items"][0]
        )

        def make_bridge():
            bridge = DiscordBridge(
                main.store,
                "unused",
                agent_id,
                agent["user_id"],
                agent["discord_binding"],
                main.dispatch_discord_prompt,
                AsyncMock(return_value=True),
            )
            bridge.get_partial_messageable = Mock(return_value=dm)
            return bridge

        bridge = make_bridge()
        stream_url = f"/api/v1/agents/{agent_id}/messages"
        guild = SimpleNamespace(id=44, type=discord.ChannelType.text, send=AsyncMock())
        for ignored in (
            incoming(1, "wrong user", sender=44),
            incoming(2, "bot message", bot=True),
            incoming(3, "guild message", channel=guild),
            incoming(4, "  "),
        ):
            client.portal.call(bridge.on_message, ignored)
        assert client.get(stream_url, headers=headers).json()["items"] == []
        dm.send.assert_not_awaited()
        guild.send.assert_not_awaited()

        first = incoming(5, "Remember my project.")
        client.portal.call(bridge.on_message, first)
        prompt = agent_receive_type(ws, "PROMPT")
        thread_id = prompt["conversation_id"]
        assert prompt["text"] == first.content
        assert (
            client.get(stream_url, headers=headers).json()["items"][0]["thread"][
                "thread_id"
            ]
            == thread_id
        )

        client.portal.call(bridge.on_message, first)
        client.portal.call(bridge.on_message, incoming(6, "What is my project?"))
        follow_up = agent_receive_type(ws, "PROMPT")
        assert follow_up["conversation_id"] == thread_id
        assert follow_up["text"] == "What is my project?"

        # A reply elsewhere in web chat must stay outside the Discord conversation.
        other = client.post(
            f"/api/v1/agents/{agent_id}/topics",
            headers=headers,
            json={"text": "Web chat"},
        ).json()
        web_prompt = agent_receive_type(ws, "PROMPT")

        for exchange, answer in (
            (web_prompt, "Web-only reply"),
            (prompt, "I remember."),
            (follow_up, "Your Discord project."),
        ):
            ws.send_json(
                {
                    "type": "PROMPT_DONE",
                    "delivery_id": exchange["delivery_id"],
                    "conversation_id": exchange["conversation_id"],
                    "status": "completed",
                    "final_text": answer,
                }
            )

        for _ in range(40):
            inside = client.get(
                f"/api/v1/threads/{thread_id}/messages", headers=headers
            ).json()
            if inside["items"][-1]["text"] == "Your Discord project.":
                break
            time.sleep(0.05)
        assert inside["items"][-1]["text"] == "Your Discord project."
        assert other["thread_id"] != thread_id

        # A fresh bridge reads the durable replies. A second restart honors the saved cursor.
        client.portal.call(make_bridge().flush_replies, 41)
        client.portal.call(make_bridge().flush_replies, 41)
        assert [call.args[0] for call in dm.send.await_args_list] == [
            "I remember.",
            "Your Discord project.",
        ]
        assert client.delete(path, headers=headers).json() == {"binding": None}
        client.portal.call(bridge.on_message, incoming(7, "After disconnect"))
        assert (
            client.get(f"/api/v1/threads/{thread_id}/messages", headers=headers).json()[
                "items"
            ][-1]["text"]
            == "Your Discord project."
        )


def test_web_bindings_are_per_agent_and_private_to_its_owner(client, monkeypatch):
    async def verify(token):
        return {
            "first.bot.token": ("101", "First Bot"),
            "second.bot.token": ("102", "Second Bot"),
            "third.bot.token": ("103", "Third Bot"),
        }.get(token)

    started = {}

    async def gateway(self):
        started[self.agent_id] = (self.token, self.discord_user_id)
        try:
            await idle_gateway(self)
        finally:
            started.pop(self.agent_id, None)

    monkeypatch.setattr(main, "verify_discord_bot", verify)
    monkeypatch.setattr(DiscordBridge, "serve", gateway)
    monkeypatch.setattr(
        DiscordBridge, "is_ready", lambda bridge: bridge.agent_id in started
    )

    def account(name, agents):
        result = client.post(
            "/api/v1/auth/signup",
            json={"email": f"{name}@discord.test", "password": "discord-test-password"},
        ).json()
        for agent in agents:
            client.portal.call(
                main.store.insert,
                "agents",
                {"id": agent, "name": agent, "user_id": result["user"]["user_id"]},
            )
        return {"Authorization": f"Bearer {result['access_token']}"}

    first, second, third = "discord-one", "discord-two", "discord-three"
    owner = account("owner", [first, second])
    other = account("other", [third])

    def path(agent):
        return f"/api/v1/agents/{agent}/discord"

    def put(agent, headers, token, user_id="104"):
        return client.put(
            path(agent),
            headers=headers,
            json={"bot_token": token, "discord_user_id": user_id},
        )

    try:
        assert client.get(path(first), headers=owner).json() == {"binding": None}
        assert put(first, owner, "first.bot.token").json()["binding"] == {
            "bot_id": "101",
            "bot_name": "First Bot",
            "discord_user_id": "104",
            "status": "connecting",
        }
        assert put(second, owner, "second.bot.token").status_code == 200
        assert put(third, other, "first.bot.token").status_code == 409
        assert put(third, other, "third.bot.token", "105").status_code == 200
        assert client.get(path(first), headers=other).status_code == 404
        assert put(first, other, "third.bot.token").status_code == 404
        assert client.delete(path(first), headers=other).status_code == 404
        assert put(first, owner, "invalid.bot.token").status_code == 400
        malformed = put(first, owner, "invalid bot token")
        assert malformed.status_code == 400
        assert "invalid bot token" not in malformed.text

        agent = client.portal.call(main.store.find_one, "agents", {"id": first})
        assert "first.bot.token" not in str(agent)
        assert agent["discord_binding"]["encrypted_token"]
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            status = client.get(path(first), headers=owner).json()["binding"]
            if status["status"] == "connected":
                break
            time.sleep(0.1)
        assert status["status"] == "connected"
        assert started == {
            first: ("first.bot.token", 104),
            second: ("second.bot.token", 104),
            third: ("third.bot.token", 105),
        }
    finally:
        for agent, headers in ((first, owner), (second, owner), (third, other)):
            client.delete(path(agent), headers=headers)
