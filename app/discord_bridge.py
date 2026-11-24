"""Discord conversation transport and backend-managed bot connections."""

from __future__ import annotations

import asyncio
import logging
import re
import time
from collections.abc import Awaitable, Callable, Iterator
from contextlib import suppress
from dataclasses import dataclass
from typing import Any

import discord
import httpx
from fastapi import HTTPException
from redis.exceptions import LockError

from app.storage import MongoStore

log = logging.getLogger("zidane.discord")
DispatchPrompt = Callable[
    [dict[str, Any], dict[str, Any] | None, dict[str, int], str], Awaitable[None]
]


def discord_snowflake(value: Any) -> bool:
    return (
        isinstance(value, str)
        and 1 <= len(value) <= 19
        and value.isascii()
        and value.isdecimal()
        and 0 < int(value) < 2**63
        and not value.startswith("0")
    )


async def verify_discord_bot(token: str) -> tuple[str, str] | None:
    async with httpx.AsyncClient(timeout=8) as client:
        response = await client.get(
            "https://discord.com/api/v10/users/@me",
            headers={"Authorization": f"Bot {token}"},
        )
        if response.status_code in (401, 403):
            return None
        response.raise_for_status()
        user = response.json()
    if not user.get("bot") or not discord_snowflake(user.get("id")):
        return None
    return user["id"], user["username"]


async def verify_discord_channel(token: str, channel_id: str) -> str | None:
    """Check the bot can see the channel and receive ordinary thread messages."""
    async with httpx.AsyncClient(
        base_url="https://discord.com/api/v10/",
        timeout=8,
        headers={"Authorization": f"Bot {token}"},
    ) as client:
        application = await client.get("oauth2/applications/@me")
        application.raise_for_status()
        if not application.json().get("flags", 0) & ((1 << 18) | (1 << 19)):
            return (
                "Enable Message Content Intent on the Discord application's Bot page."
            )
        channel = await client.get(f"channels/{channel_id}")
        if channel.status_code in (403, 404):
            return "The bot cannot see that channel. Check the channel ID and its Discord permissions."
        channel.raise_for_status()
        if channel.json().get("type") != discord.ChannelType.text.value:
            return "Choose a Discord server text channel."
    return None


def discord_status_key(revision: str) -> str:
    return f"zidane:discord:status:{revision}"


def discord_chunks(text: str) -> Iterator[str]:
    """Keep every Discord message within 2,000 UTF-16 code units."""
    start = units = 0
    for index, char in enumerate(text):
        width = 1 if ord(char) <= 0xFFFF else 2
        if units + width > 2_000:
            yield text[start:index]
            start, units = index, 0
        units += width
    if start < len(text):
        yield text[start:]


MIRROR_RESUMABLE = re.compile(
    r"[a-f0-9]{8}|[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}|cron-[a-z0-9-]{8,200}"
)


def mirror_text(
    message: dict[str, Any], title: str | None, resume_id: str | None
) -> str:
    """How something the agent said in web chat reads in the owner's Discord DM.

    The conversation is named first, because a DM is one stream and the web is many:
    without it two conversations interleave into one unreadable transcript. The resume
    hint is the way back into that conversation from Discord.
    """
    parts = []
    if title:
        parts.append(f"**{discord.utils.escape_markdown(title[:80])}**")
    parts.append(message.get("text") or "")
    if resume_id:
        parts.append(f"-# Send `!resume {resume_id}` to reply here.")
    return "\n".join(parts)


class DiscordBridge(discord.Client):
    def __init__(
        self,
        store: MongoStore,
        token: str,
        agent_id: str,
        owner_id: str,
        binding: dict[str, Any],
        dispatch: DispatchPrompt,
        owns_lease: Callable[[], Awaitable[bool]],
    ):
        intents = discord.Intents.none()
        # Discord includes DM content without the privileged Message Content intent.
        intents.dm_messages = True
        self.text_channel_id = int(binding.get("discord_channel_id") or 0)
        if self.text_channel_id:
            intents.guilds = intents.guild_messages = intents.message_content = True
        super().__init__(
            intents=intents, allowed_mentions=discord.AllowedMentions.none()
        )
        self.store = store
        self.token = token
        self.agent_id = agent_id
        self.owner_id = owner_id
        self.bot_id = int(binding["bot_id"])
        self.discord_user_id = int(binding["discord_user_id"])
        self.revision = binding["revision"]
        self.dispatch_prompt = dispatch
        self.owns_lease = owns_lease
        self.conversation_lock = asyncio.Lock()
        self.stopping = False
        self.direct_channel_id: int | None = None

    async def serve(self) -> None:
        async with self:
            outgoing = asyncio.create_task(
                self.deliver_replies(), name="discord-replies"
            )
            try:
                await self.start(self.token)
            except discord.LoginFailure:
                log.error("Discord rejected the bot token")
            except Exception as exc:
                log.error("Discord client stopped (%s)", type(exc).__name__)
            finally:
                self.stopping = True
                outgoing.cancel()
                await asyncio.gather(outgoing, return_exceptions=True)
                # Drain any in-flight inbound request before the control plane shuts down.
                async with self.conversation_lock:
                    pass

    async def on_ready(self) -> None:
        log.info("Discord bridge connected for agent %s", self.agent_id)

    async def active_agent(self) -> dict[str, Any] | None:
        if self.stopping or not await self.owns_lease():
            return None
        return await self.store.find_one(
            "agents",
            {
                "id": self.agent_id,
                "user_id": self.owner_id,
                "discord_binding.revision": self.revision,
            },
        )

    async def binding_thread(
        self, agent: dict[str, Any], bot_id: int
    ) -> dict[str, Any] | None:
        return await self.store.find_one(
            "threads",
            {
                **self.thread_scope(agent, bot_id),
                "discord.parent_channel_id": {"$exists": False},
                "discord.superseded": {"$ne": True},
            },
        )

    def thread_scope(self, agent: dict[str, Any], bot_id: int) -> dict[str, Any]:
        return {
            "agent_id": self.agent_id,
            "user_id": agent["user_id"],
            "room_id": None,
            "discord.bot_id": bot_id,
            "discord.user_id": self.discord_user_id,
        }

    async def clear_current_thread(self, thread: dict[str, Any] | None) -> None:
        if thread:
            await self.store.update(
                "threads", thread["id"], {"discord.superseded": True}
            )

    async def command_reply(
        self,
        text: str,
        agent: dict[str, Any],
        thread: dict[str, Any] | None,
        binding: dict[str, int],
    ) -> str | None:
        command, *arguments = text.split(maxsplit=1)
        scope = {
            **self.thread_scope(agent, binding["bot_id"]),
            "discord.channel_id": binding["channel_id"],
            "discord.parent_channel_id": {"$exists": False},
        }
        if command.casefold() == "!new" and not arguments:
            await self.clear_current_thread(thread)
            return "Your next message will start a new Zidane conversation."
        if command.casefold() == "!threads" and not arguments:
            threads = await self.store.find_many(
                "threads", scope, sort=[("last_activity", -1)], limit=10
            )
            if not threads:
                return "Send a message to start your first Zidane conversation."
            lines = ["Recent conversations. Use `!resume <id>` to switch."]
            for item in threads:
                title = discord.utils.escape_markdown(item["title"][:80])
                current = " (current)" if thread and item["id"] == thread["id"] else ""
                lines.append(f"`{item['id'][:8]}` {title}{current}")
            return "\n".join(lines)
        if command.casefold() != "!resume":
            return None
        target_id = arguments[0].strip().lower() if arguments else ""
        if not MIRROR_RESUMABLE.fullmatch(target_id):
            return "Use `!resume <id>`. Find recent IDs with `!threads`."
        matches = await self.store.find_many(
            "threads", {**scope, "id": {"$regex": f"^{re.escape(target_id)}"}}, limit=2
        )
        if not matches and (agent.get("discord_binding") or {}).get("mirror_web"):
            # A conversation mirrored here from web chat — a scheduled run's report, a
            # topic started in the browser — names its id so it can be picked up here.
            matches = await self.store.find_many(
                "threads",
                {
                    "agent_id": self.agent_id,
                    "user_id": agent["user_id"],
                    "room_id": None,
                    "discord": {"$exists": False},
                    "id": {"$regex": f"^{re.escape(target_id)}"},
                },
                limit=2,
            )
            if len(matches) == 1:
                await self.adopt_web_thread(matches[0], thread, binding)
                title = discord.utils.escape_markdown(matches[0]["title"][:80])
                return f"Your next message will continue **{title}**."
        if not matches:
            return (
                "I couldn't find that conversation. Use `!threads` to see recent IDs."
            )
        if len(matches) > 1:
            return "That ID matches multiple conversations. Copy the full ID from Zidane web chat."
        target = matches[0]
        if not thread or thread["id"] != target["id"]:
            await self.clear_current_thread(thread)
            await self.store.update(
                "threads", target["id"], {"discord.superseded": False}
            )
        title = discord.utils.escape_markdown(target["title"][:80])
        return f"Your next message will continue **{title}**."

    async def on_message(self, message: discord.Message) -> None:
        bot = self.user
        if (
            bot is None
            or bot.id != self.bot_id
            or message.author.bot
            or message.author.id != self.discord_user_id
        ):
            return
        channel = message.channel
        direct = channel.type == discord.ChannelType.private
        opens_thread = (
            self.text_channel_id
            and channel.type == discord.ChannelType.text
            and channel.id == self.text_channel_id
            and any(mention.id == bot.id for mention in message.mentions)
        )
        follows_thread = (
            self.text_channel_id
            and channel.type == discord.ChannelType.public_thread
            and channel.parent_id == self.text_channel_id
        )
        if not (direct or opens_thread or follows_thread):
            return
        text = message.content.strip()
        if opens_thread:
            text = re.sub(rf"<@!?{bot.id}>", "", text).strip()
        if not text:
            return

        async with self.conversation_lock:
            if self.stopping:
                return
            try:
                agent = await self.active_agent()
                if agent is None:
                    return
                claimed = await self.store.redis.set(
                    f"zidane:discord:received:{bot.id}:{message.id}",
                    "1",
                    ex=86400,
                    nx=True,
                )
                if not claimed:
                    return
                binding = {
                    "bot_id": bot.id,
                    "user_id": message.author.id,
                    "channel_id": channel.id,
                }
                if direct:
                    thread = await self.binding_thread(agent, bot.id)
                    if thread and thread["discord"]["channel_id"] != channel.id:
                        return
                    if reply := await self.command_reply(text, agent, thread, binding):
                        for chunk in discord_chunks(reply):
                            await channel.send(chunk, suppress_embeds=True)
                        return
                else:
                    binding["parent_channel_id"] = self.text_channel_id
                    if opens_thread:
                        # A Discord thread created from a message shares its message ID.
                        binding["channel_id"] = message.id
                    thread = await self.store.find_one(
                        "threads",
                        {
                            **self.thread_scope(agent, bot.id),
                            "discord.parent_channel_id": self.text_channel_id,
                            "discord.channel_id": binding["channel_id"],
                        },
                    )
                    if opens_thread:
                        if thread:
                            return
                        channel = await self.open_channel_thread(message, text)
                        if channel is None:
                            return
                    elif not thread:
                        return
                await self.dispatch_prompt(agent, thread, binding, text)
            except HTTPException as exc:
                if exc.status_code == 409:
                    await channel.send(
                        "The Zidane agent is offline. Try again when it reconnects."
                    )
                else:
                    log.warning("Discord prompt rejected with HTTP %s", exc.status_code)
                    await channel.send("Zidane could not accept this message.")
            except Exception as exc:
                log.warning("Discord prompt failed (%s)", type(exc).__name__)
                await channel.send("Zidane could not accept this message.")
            else:
                # Discord can reject the reaction even though Zidane accepted the prompt.
                try:
                    async with asyncio.timeout(3):
                        await message.add_reaction("👀")
                except (discord.HTTPException, TimeoutError) as exc:
                    log.debug("Discord acknowledgment failed (%s)", type(exc).__name__)

    async def adopt_web_thread(
        self,
        target: dict[str, Any],
        current: dict[str, Any] | None,
        binding: dict[str, int],
    ) -> None:
        """Make a web conversation the DM's current one.

        Its reply cursor starts at the newest thing the agent already said there: that
        was mirrored when it was said, and sending the history again would repeat it.
        """
        newest = await self.store.find_many(
            "messages",
            {
                "agent_id": self.agent_id,
                "thread_id": target["id"],
                "author_type": "agent",
                "author_id": self.agent_id,
            },
            sort=[("created", -1), ("_id", -1)],
            limit=1,
        )
        adopted: dict[str, Any] = {**binding, "superseded": False}
        if newest:
            adopted["last_reply"] = {
                "created": newest[0]["created"],
                "id": newest[0]["id"],
            }
        await self.clear_current_thread(current)
        await self.store.update("threads", target["id"], {"discord": adopted})

    async def direct_channel(self, agent: dict[str, Any], bot_id: int):
        if self.direct_channel_id is None:
            known = await self.store.find_many(
                "threads",
                {
                    **self.thread_scope(agent, bot_id),
                    "discord.parent_channel_id": {"$exists": False},
                },
                sort=[("last_activity", -1)],
                limit=1,
            )
            if known:
                self.direct_channel_id = int(known[0]["discord"]["channel_id"])
            else:
                user = self.get_user(self.discord_user_id) or await self.fetch_user(
                    self.discord_user_id
                )
                self.direct_channel_id = (user.dm_channel or await user.create_dm()).id
        return self.get_partial_messageable(self.direct_channel_id)

    async def flush_mirror(self, bot_id: int) -> None:
        """Post what the agent says in web chat to the owner's DM, when asked to.

        Everything the agent wrote on its own stream and in its direct conversations —
        replies, and the events the control plane writes for it (a scheduled run's
        report, a connector going down, a refused reply). Rooms are left out: they are
        shared, and this DM is one person's. So is anything Discord already carries: the
        DM's current conversation and every channel thread are delivered by
        `flush_replies`, and mirroring them would say everything twice.
        """
        agent = await self.active_agent()
        if not agent:
            return
        settings = agent.get("discord_binding") or {}
        if not settings.get("mirror_web"):
            return
        cursor = settings.get("mirror_cursor")
        if not cursor:
            # Mirroring starts now, never with the backlog.
            await self.save_mirror_cursor({"created": time.time(), "id": ""})
            return
        query: dict[str, Any] = {
            "agent_id": self.agent_id,
            "room_id": None,
            "author_type": "agent",
            "author_id": self.agent_id,
            "echo_of": {"$exists": False},
            "$or": [
                {"created": {"$gt": cursor["created"]}},
                {"created": cursor["created"], "_id": {"$gt": cursor["id"]}},
            ],
        }
        messages = await self.store.find_many(
            "messages", query, sort=[("created", 1), ("_id", 1)], limit=25
        )
        if not messages:
            return
        channel = await self.direct_channel(agent, bot_id)
        for message in messages:
            title = resume_id = None
            carried_by_discord = False
            if message.get("thread_id"):
                thread = await self.store.find_one(
                    "threads", {"id": message["thread_id"]}
                )
                carried = (thread or {}).get("discord")
                carried_by_discord = bool(carried) and bool(
                    carried.get("parent_channel_id") or not carried.get("superseded")
                )
                if thread:
                    title, resume_id = thread["title"], thread["id"]
            else:
                # A main-stream event that opened a thread — a scheduled run — names it.
                opened = await self.store.find_one(
                    "threads", {"parent_message_id": message["id"]}
                )
                if opened and not opened.get("discord"):
                    resume_id = opened["id"]
            if not carried_by_discord:
                text = mirror_text(message, title, resume_id)
                for index, chunk in enumerate(discord_chunks(text)):
                    if not chunk.strip():
                        continue
                    async with self.conversation_lock:
                        if not await self.active_agent():
                            return
                        nonce = message["id"].replace("-", "")[:21] + f"{index:04x}"
                        await channel.send(chunk, nonce=nonce, suppress_embeds=True)
            await self.save_mirror_cursor(
                {"created": message["created"], "id": message["id"]}
            )

    async def save_mirror_cursor(self, cursor: dict[str, Any]) -> None:
        await self.store.update_where(
            "agents",
            {"id": self.agent_id, "discord_binding.revision": self.revision},
            {"$set": {"discord_binding.mirror_cursor": cursor}},
        )

    async def open_channel_thread(
        self, message: discord.Message, text: str
    ) -> discord.Thread | None:
        title = " ".join(text.split())[:50]
        try:
            return await message.create_thread(name=f"Zidane · {title}")
        except discord.Forbidden:
            await message.channel.send(
                "Zidane needs permission to create public threads here."
            )
        except discord.HTTPException as exc:
            if exc.code != 160004:  # A thread already exists for this message.
                raise
            thread = await self.fetch_channel(message.id)
            if (
                isinstance(thread, discord.Thread)
                and thread.owner_id == self.bot_id
                and thread.parent_id == self.text_channel_id
            ):
                return thread
        return None

    async def deliver_replies(self) -> None:
        # The agent can finish on any replica. Read persisted replies and checkpoint
        # successful deliveries so a bridge restart can pick up where it left off.
        while True:
            try:
                bot = self.user
                if bot and bot.id == self.bot_id and self.is_ready():
                    await self.flush_replies(bot.id)
                    await self.flush_mirror(bot.id)
            except Exception as exc:
                log.warning("Discord reply delivery failed (%s)", type(exc).__name__)
                await asyncio.sleep(15)
            else:
                await asyncio.sleep(3)

    async def flush_replies(self, bot_id: int) -> None:
        agent = await self.active_agent()
        if not agent:
            return
        thread = await self.binding_thread(agent, bot_id)
        threads = [thread] if thread else []
        if self.text_channel_id:
            threads.extend(
                await self.store.find_many(
                    "threads",
                    {
                        **self.thread_scope(agent, bot_id),
                        "discord.parent_channel_id": self.text_channel_id,
                        "$expr": {
                            "$gt": [
                                "$discord.reply_activity",
                                {"$ifNull": ["$discord.last_reply.created", 0]},
                            ]
                        },
                    },
                )
            )
        for thread in threads:
            try:
                await self.flush_thread_replies(thread)
            except (discord.Forbidden, discord.NotFound):
                # An inaccessible Discord conversation must not block the others.
                continue

    async def flush_thread_replies(self, thread: dict[str, Any]) -> None:
        binding = thread["discord"]
        query = {
            "agent_id": self.agent_id,
            "thread_id": thread["id"],
            "author_type": "agent",
            "author_id": self.agent_id,
        }
        if cursor := binding.get("last_reply"):
            query["$or"] = [
                {"created": {"$gt": cursor["created"]}},
                {"created": cursor["created"], "_id": {"$gt": cursor["id"]}},
            ]
        replies = await self.store.find_many(
            "messages", query, sort=[("created", 1), ("_id", 1)], limit=25
        )
        channel = self.get_partial_messageable(binding["channel_id"])
        for reply in replies:
            for index, chunk in enumerate(discord_chunks(reply["text"])):
                if not chunk.strip():
                    continue
                async with self.conversation_lock:
                    if not await self.active_agent() or not await self.store.find_one(
                        "threads",
                        {"id": thread["id"], "discord.superseded": {"$ne": True}},
                    ):
                        return
                    # Discord enforces uniqueness for recent bot messages with this
                    # nonce, so a quick retry can safely resend a partial response.
                    nonce = reply["id"].replace("-", "")[:21] + f"{index:04x}"
                    await channel.send(chunk, nonce=nonce, suppress_embeds=True)
            await self.store.update(
                "threads",
                thread["id"],
                {
                    "discord.last_reply": {
                        "created": reply["created"],
                        "id": reply["id"],
                    }
                },
            )


@dataclass
class BotConnection:
    revision: str
    retry_at: float
    bridge: DiscordBridge | None = None
    task: asyncio.Task[None] | None = None


class DiscordManager:
    """Reconcile saved bot bindings on one backend replica at a time."""

    def __init__(self, store: MongoStore, dispatch: DispatchPrompt):
        self.store = store
        self.dispatch = dispatch
        self.lease = store.redis.lock("zidane:discord:manager", timeout=20)
        self.connections: dict[str, BotConnection] = {}

    async def run(self) -> None:
        while True:
            try:
                if await self.lease.acquire(blocking=False):
                    try:
                        while True:
                            await self.reconcile()
                            await asyncio.sleep(3)
                            await self.lease.extend(20, replace_ttl=True)
                    finally:
                        try:
                            await self.stop()
                        finally:
                            with suppress(LockError):
                                await self.lease.release()
            except Exception as exc:
                log.warning("Discord manager will retry (%s)", type(exc).__name__)
            await asyncio.sleep(3)

    async def stop(self) -> None:
        tasks = [
            connection.task
            for connection in self.connections.values()
            if connection.task
        ]
        self.connections.clear()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def reconcile(self) -> None:
        rows = await self.store.find_many(
            "agents",
            {"discord_binding.bot_id": {"$type": "string"}},
            fields=["id", "user_id", "discord_binding"],
        )
        bindings = {row["id"]: row for row in rows}
        retired = []
        for agent_id, connection in list(self.connections.items()):
            row = bindings.get(agent_id)
            if row and row["discord_binding"]["revision"] == connection.revision:
                continue
            if connection.task:
                connection.task.cancel()
                retired.append(connection.task)
            del self.connections[agent_id]
        await asyncio.gather(*retired, return_exceptions=True)

        timestamp = asyncio.get_running_loop().time()
        async with self.store.redis.pipeline(transaction=False) as statuses:
            for agent_id, row in bindings.items():
                binding = row["discord_binding"]
                connection = self.connections.get(agent_id)
                if connection is None or (
                    (connection.task is None or connection.task.done())
                    and connection.retry_at <= timestamp
                ):
                    connection = self.connections[agent_id] = self.connect(
                        row, timestamp
                    )
                status = "disconnected"
                if connection.task and not connection.task.done():
                    status = (
                        "connected" if connection.bridge.is_ready() else "connecting"
                    )
                statuses.set(discord_status_key(binding["revision"]), status, ex=12)
            await statuses.execute()

    def connect(self, row: dict[str, Any], timestamp: float) -> BotConnection:
        binding = row["discord_binding"]
        connection = BotConnection(binding["revision"], timestamp + 60)
        try:
            token = self.store.crypto.decrypt(
                binding["encrypted_token"].encode()
            ).decode()
            connection.bridge = DiscordBridge(
                self.store,
                token,
                row["id"],
                row["user_id"],
                binding,
                self.dispatch,
                self.lease.owned,
            )
            connection.task = asyncio.create_task(
                connection.bridge.serve(), name="discord-bot"
            )
        except Exception as exc:
            log.warning(
                "Could not start Discord bot for agent %s (%s)",
                row["id"],
                type(exc).__name__,
            )
        return connection
