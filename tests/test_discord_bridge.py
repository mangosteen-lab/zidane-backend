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


def test_discord_routes_dms_and_channel_threads_to_separate_conversations(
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
    verify_channel = AsyncMock(return_value=None)
    monkeypatch.setattr(main, "verify_discord_channel", verify_channel)
    dm = SimpleNamespace(id=42, type=discord.ChannelType.private, send=AsyncMock())

    def incoming(
        message_id, content, *, sender=43, bot=False, channel=dm, mentioned=False
    ):
        return SimpleNamespace(
            author=SimpleNamespace(id=sender, bot=bot),
            channel=channel,
            content=content,
            id=message_id,
            mentions=[SimpleNamespace(id=41)] if mentioned else [],
            create_thread=AsyncMock(),
            add_reaction=AsyncMock(),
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
            ignored.add_reaction.assert_not_awaited()
        assert client.get(stream_url, headers=headers).json()["items"] == []
        dm.send.assert_not_awaited()
        guild.send.assert_not_awaited()

        first = incoming(5, "Remember my project.")
        client.portal.call(bridge.on_message, first)
        prompt = agent_receive_type(ws, "PROMPT")
        first.add_reaction.assert_awaited_once_with("👀")
        thread_id = prompt["conversation_id"]
        assert prompt["text"] == first.content
        assert (
            client.get(stream_url, headers=headers).json()["items"][0]["thread"][
                "thread_id"
            ]
            == thread_id
        )

        client.portal.call(bridge.on_message, first)
        first.add_reaction.assert_awaited_once_with("👀")
        second = incoming(6, "What is my project?")
        second.add_reaction.side_effect = discord.Forbidden(
            SimpleNamespace(status=403, reason="Forbidden"), "Missing permissions"
        )
        client.portal.call(bridge.on_message, second)
        second.add_reaction.assert_awaited_once_with("👀")
        dm.send.assert_not_awaited()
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
        dm.send.reset_mock()
        client.portal.call(bridge.on_message, incoming(7, "!new"))
        dm.send.assert_awaited_once_with(
            "Your next message will start a new Zidane conversation.",
            suppress_embeds=True,
        )
        assert len(client.get(stream_url, headers=headers).json()["items"]) == 2

        fresh_bridge = make_bridge()
        client.portal.call(fresh_bridge.on_message, incoming(8, "A different question"))
        fresh = agent_receive_type(ws, "PROMPT")
        fresh_id = fresh["conversation_id"]
        assert fresh["text"] == "A different question"
        assert fresh_id not in {thread_id, other["thread_id"]}

        client.portal.call(fresh_bridge.on_message, incoming(9, "!threads"))
        listing = dm.send.await_args.args[0]
        assert f"`{thread_id[:8]}` Remember my project." in listing
        assert f"`{fresh_id[:8]}` A different question (current)" in listing
        assert other["thread_id"][:8] not in listing

        client.portal.call(
            fresh_bridge.on_message, incoming(10, f"!resume {other['thread_id']}")
        )
        assert "couldn't find" in dm.send.await_args.args[0]
        client.portal.call(
            fresh_bridge.on_message, incoming(11, f"!resume {thread_id[:8]}")
        )
        assert "Remember my project." in dm.send.await_args.args[0]
        client.portal.call(
            make_bridge().on_message, incoming(12, "Continue my project")
        )
        resumed = agent_receive_type(ws, "PROMPT")
        assert resumed["conversation_id"] == thread_id
        assert resumed["text"] == "Continue my project"

        fresh_url = f"/api/v1/threads/{fresh_id}/messages"
        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": fresh["delivery_id"],
                "conversation_id": fresh_id,
                "status": "completed",
                "final_text": "Reply to the other Discord conversation",
            }
        )
        for _ in range(40):
            updated = client.get(fresh_url, headers=headers).json()
            if updated["items"]:
                break
            time.sleep(0.05)
        assert updated["items"][0]["text"] == "Reply to the other Discord conversation"
        dm.send.reset_mock()
        client.portal.call(fresh_bridge.flush_replies, 41)
        dm.send.assert_not_awaited()

        client.portal.call(fresh_bridge.on_message, incoming(13, f"!resume {fresh_id}"))
        dm.send.reset_mock()
        client.portal.call(fresh_bridge.flush_replies, 41)
        assert dm.send.await_args.args[0] == "Reply to the other Discord conversation"

        assert (
            client.patch(
                path, headers=headers, json={"discord_channel_id": "44"}
            ).json()["binding"]["discord_channel_id"]
            == "44"
        )
        verify_channel.assert_awaited_once_with("test.token", "44")
        agent = client.portal.call(main.store.find_one, "agents", {"id": agent_id})
        channel_bridge = make_bridge()
        assert channel_bridge.intents.message_content
        parent = SimpleNamespace(id=44, type=discord.ChannelType.text, send=AsyncMock())
        wrong_channel = SimpleNamespace(
            id=45, type=discord.ChannelType.text, send=AsyncMock()
        )
        native_thread = SimpleNamespace(
            id=20,
            parent_id=44,
            type=discord.ChannelType.public_thread,
            send=AsyncMock(),
        )
        ignored_messages = [
            incoming(15, "No mention", channel=parent),
            incoming(16, "<@41> Wrong user", sender=44, channel=parent, mentioned=True),
            incoming(17, "<@41> Wrong channel", channel=wrong_channel, mentioned=True),
            incoming(18, "Unlinked Discord thread", channel=native_thread),
        ]
        for ignored in ignored_messages:
            client.portal.call(channel_bridge.on_message, ignored)
            ignored.create_thread.assert_not_awaited()
        assert len(client.get(stream_url, headers=headers).json()["items"]) == 3

        mention = incoming(20, "<@41> Channel question", channel=parent, mentioned=True)
        mention.create_thread.return_value = native_thread
        client.portal.call(channel_bridge.on_message, mention)
        channel_prompt = agent_receive_type(ws, "PROMPT")
        mention.add_reaction.assert_awaited_once_with("👀")
        assert channel_prompt["text"] == "Channel question"
        channel_thread_id = channel_prompt["conversation_id"]
        assert channel_thread_id not in {thread_id, fresh_id, other["thread_id"]}
        client.portal.call(channel_bridge.on_message, mention)
        mention.create_thread.assert_awaited_once_with(name="Zidane · Channel question")

        thread_message = incoming(21, "Channel follow-up", channel=native_thread)
        client.portal.call(channel_bridge.on_message, thread_message)
        follow = agent_receive_type(ws, "PROMPT")
        thread_message.add_reaction.assert_awaited_once_with("👀")
        assert follow["conversation_id"] == channel_thread_id
        assert follow["text"] == "Channel follow-up"
        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "conversation_id": channel_thread_id,
                "delivery_id": follow["delivery_id"],
                "status": "completed",
                "final_text": "Answer for the public thread",
            }
        )
        channel_url = f"/api/v1/threads/{channel_thread_id}/messages"
        for _ in range(40):
            if (
                client.get(channel_url, headers=headers).json()["items"][-1]["text"]
                == "Answer for the public thread"
            ):
                break
            time.sleep(0.05)
        channel_bridge.get_partial_messageable = Mock(
            side_effect={20: native_thread, 42: dm}.__getitem__
        )
        dm.send.reset_mock()
        client.portal.call(channel_bridge.flush_replies, 41)
        client.portal.call(channel_bridge.flush_replies, 41)
        assert [call.args[0] for call in native_thread.send.await_args_list] == [
            "Answer for the public thread"
        ]
        dm.send.assert_not_awaited()
        parent.send.assert_not_awaited()
        assert client.delete(path, headers=headers).json() == {"binding": None}
        client.portal.call(channel_bridge.on_message, incoming(22, "After disconnect"))
        assert (
            client.get(f"/api/v1/threads/{thread_id}/messages", headers=headers).json()[
                "items"
            ][-1]["text"]
            == "Continue my project"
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
            "discord_channel_id": "",
            "mirror_web": False,
            "status": "connecting",
        }
        assert put(second, owner, "second.bot.token").status_code == 200
        assert put(third, other, "first.bot.token").status_code == 409
        assert put(third, other, "third.bot.token", "105").status_code == 200
        assert client.get(path(first), headers=other).status_code == 404
        assert put(first, other, "third.bot.token").status_code == 404
        assert client.delete(path(first), headers=other).status_code == 404
        assert (
            client.patch(
                path(first), headers=other, json={"discord_channel_id": "200"}
            ).status_code
            == 404
        )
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


def test_web_chat_is_mirrored_to_the_owners_dm_when_asked(client, monkeypatch):
    """Replies and events from web chat reach the DM once each, and can be resumed."""
    headers = {
        "Authorization": "Bearer "
        + client.post(
            "/api/v1/auth/signup",
            json={"email": "mirror@example.test", "password": "discord-test-password"},
        ).json()["access_token"]
    }
    key = client.post(
        "/api/v1/agent-keys", headers=headers, json={"name": "mirror"}
    ).json()["api_key"]
    monkeypatch.setattr(
        DiscordBridge, "user", PropertyMock(return_value=SimpleNamespace(id=61))
    )
    monkeypatch.setattr(DiscordBridge, "serve", idle_gateway)
    monkeypatch.setattr(
        main, "verify_discord_bot", AsyncMock(return_value=("61", "Mirror bot"))
    )
    dm = SimpleNamespace(id=62, type=discord.ChannelType.private, send=AsyncMock())

    def incoming(message_id, content):
        return SimpleNamespace(
            author=SimpleNamespace(id=63, bot=False),
            channel=dm,
            content=content,
            id=message_id,
            mentions=[],
            create_thread=AsyncMock(),
            add_reaction=AsyncMock(),
        )

    def wait_for(url, predicate):
        for _ in range(40):
            items = client.get(url, headers=headers).json()["items"]
            if predicate(items):
                return items
            time.sleep(0.05)
        raise AssertionError(f"{url} never settled")

    with client.websocket_connect("/ws/agent") as ws:
        ws.send_json(
            {
                "type": "REGISTER",
                "api_key": key,
                "name": "mirror-agent",
                "version": "1.0.0",
                "capacity": 2,
            }
        )
        agent_id = agent_receive_type(ws, "REGISTERED")["agent_id"]
        path = f"/api/v1/agents/{agent_id}/discord"
        client.put(
            path,
            headers=headers,
            json={"bot_token": "mirror.token", "discord_user_id": "63"},
        )

        def make_bridge():
            agent = client.portal.call(main.store.find_one, "agents", {"id": agent_id})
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
            bridge.get_user = Mock(
                return_value=SimpleNamespace(dm_channel=SimpleNamespace(id=62))
            )
            return bridge

        # Off by default: a web reply stays in web chat.
        assert (
            client.get(path, headers=headers).json()["binding"]["mirror_web"] is False
        )
        client.post(
            f"/api/v1/agents/{agent_id}/topics", headers=headers, json={"text": "Early"}
        )
        early = agent_receive_type(ws, "PROMPT")
        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": early["delivery_id"],
                "conversation_id": early["conversation_id"],
                "status": "completed",
                "final_text": "Before the mirror",
            }
        )
        wait_for(
            f"/api/v1/threads/{early['conversation_id']}/messages",
            lambda items: len(items) == 1,
        )
        client.portal.call(make_bridge().flush_mirror, 61)
        dm.send.assert_not_awaited()

        # Turned on, it starts from now: the reply above is history, not news.
        turned_on = client.patch(path, headers=headers, json={"mirror_web": True})
        assert turned_on.json()["binding"]["mirror_web"] is True
        client.portal.call(make_bridge().flush_mirror, 61)
        dm.send.assert_not_awaited()

        topic = client.post(
            f"/api/v1/agents/{agent_id}/topics",
            headers=headers,
            json={"text": "Which CVEs are open?"},
        ).json()
        asked = agent_receive_type(ws, "PROMPT")
        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": asked["delivery_id"],
                "conversation_id": asked["conversation_id"],
                "status": "completed",
                "final_text": "Two, both upstream.",
            }
        )
        wait_for(
            f"/api/v1/threads/{topic['thread_id']}/messages",
            lambda items: len(items) == 1,
        )
        run = "cron-task-9-0a1b2c3d"
        ws.send_json(
            {
                "type": "TASK_REPORT",
                "task_id": "task-9",
                "name": "Regular fix the CVE",
                "conversation_id": run,
                "status": "success",
                "duration_ms": 5_000,
                "prompt": "Fix the CVEs.",
                "output": "Opened two PRs.",
            }
        )
        agent_receive_type(ws, "TASK_REPORT_ACK")

        bridge = make_bridge()
        client.portal.call(bridge.flush_mirror, 61)
        sent = [call.args[0] for call in dm.send.await_args_list]
        assert sent[0] == (
            "**Which CVEs are open?**\nTwo, both upstream.\n"
            f"-# Send `!resume {topic['thread_id']}` to reply here."
        )
        # The run's event is mirrored, and its thread's copy of the report is not.
        assert len(sent) == 2
        assert "“Regular fix the CVE” completed" in sent[1]
        assert f"`!resume {run}`" in sent[1]
        dm.send.reset_mock()
        client.portal.call(make_bridge().flush_mirror, 61)
        dm.send.assert_not_awaited()

        # The resume hint works: a mirrored conversation becomes the DM's current one.
        client.portal.call(bridge.on_message, incoming(70, f"!resume {run}"))
        assert "continue **Regular fix the CVE**" in dm.send.await_args.args[0]
        client.portal.call(bridge.on_message, incoming(71, "Did the PRs pass?"))
        follow = agent_receive_type(ws, "PROMPT")
        assert follow["conversation_id"] == run
        assert follow["text"] == "Did the PRs pass?"

        # Discord now carries that conversation itself, so the mirror leaves it alone —
        # and its history is not replayed.
        dm.send.reset_mock()
        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": follow["delivery_id"],
                "conversation_id": run,
                "status": "completed",
                "final_text": "Both green.",
            }
        )
        wait_for(
            f"/api/v1/threads/{run}/messages",
            lambda items: items[-1]["text"] == "Both green.",
        )
        client.portal.call(bridge.flush_replies, 61)
        client.portal.call(bridge.flush_mirror, 61)
        assert [call.args[0] for call in dm.send.await_args_list] == ["Both green."]

        # Off again, nothing more is mirrored.
        client.patch(path, headers=headers, json={"mirror_web": False})
        dm.send.reset_mock()
        client.post(
            f"/api/v1/agents/{agent_id}/topics", headers=headers, json={"text": "Late"}
        )
        late = agent_receive_type(ws, "PROMPT")
        ws.send_json(
            {
                "type": "PROMPT_DONE",
                "delivery_id": late["delivery_id"],
                "conversation_id": late["conversation_id"],
                "status": "completed",
                "final_text": "After the mirror",
            }
        )
        wait_for(
            f"/api/v1/threads/{late['conversation_id']}/messages",
            lambda items: len(items) == 1,
        )
        client.portal.call(make_bridge().flush_mirror, 61)
        dm.send.assert_not_awaited()
