"""Discord DM transport and backend-managed bot connections."""

from __future__ import annotations

import asyncio
import logging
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
        self.incoming = asyncio.Lock()
        self.stopping = False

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
                async with self.incoming:
                    pass

    async def on_ready(self) -> None:
        log.info("Discord DM bridge connected for agent %s", self.agent_id)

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
                "agent_id": self.agent_id,
                "user_id": agent["user_id"],
                "room_id": None,
                "discord.bot_id": bot_id,
                "discord.user_id": self.discord_user_id,
            },
        )

    async def on_message(self, message: discord.Message) -> None:
        bot = self.user
        if (
            bot is None
            or bot.id != self.bot_id
            or message.channel.type != discord.ChannelType.private
            or message.author.bot
            or message.author.id != self.discord_user_id
        ):
            return
        text = message.content.strip()
        if not text:
            return

        async with self.incoming:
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
                thread = await self.binding_thread(agent, bot.id)
                binding = {
                    "bot_id": bot.id,
                    "user_id": message.author.id,
                    "channel_id": message.channel.id,
                }
                if thread and thread["discord"]["channel_id"] != message.channel.id:
                    return
                await self.dispatch_prompt(agent, thread, binding, text)
            except HTTPException as exc:
                if exc.status_code == 409:
                    await message.channel.send(
                        "The Zidane agent is offline. Try again when it reconnects."
                    )
                else:
                    log.warning("Discord prompt rejected with HTTP %s", exc.status_code)
                    await message.channel.send("Zidane could not accept this message.")
            except Exception as exc:
                log.warning("Discord prompt failed (%s)", type(exc).__name__)
                await message.channel.send("Zidane could not accept this message.")

    async def deliver_replies(self) -> None:
        # The agent can finish on any replica. Read persisted replies and checkpoint
        # successful deliveries so a bridge restart can pick up where it left off.
        while True:
            try:
                bot = self.user
                if bot and bot.id == self.bot_id and self.is_ready():
                    await self.flush_replies(bot.id)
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
        if not thread:
            return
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
                if chunk.strip():
                    if not await self.active_agent():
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
