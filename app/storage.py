from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from cryptography.fernet import Fernet
from pymongo import ASCENDING, DESCENDING, AsyncMongoClient
from redis.asyncio import Redis


def _public(document: dict[str, Any] | None) -> dict[str, Any] | None:
    if document is None:
        return None
    result = dict(document)
    result["id"] = str(result.pop("_id"))
    return result


class MongoStore:
    """MongoDB is the durable source of truth; Redis holds only ephemeral coordination."""

    def __init__(self) -> None:
        self.mongo_uri = os.getenv("ZIDANE_MONGO_URI", "mongodb://127.0.0.1:17017")
        self.mongo_db_name = os.getenv("ZIDANE_MONGO_DB", "zidane")
        self.redis_url = os.getenv("ZIDANE_REDIS_URL", "redis://127.0.0.1:17079/0")
        self.root = Path(os.getenv("ZIDANE_DATA_DIR", "/var/lib/zidane"))
        self.root.mkdir(parents=True, exist_ok=True)
        os.chmod(self.root, 0o700)
        self.archive_dir = self.root / "archives"
        self.archive_dir.mkdir(parents=True, exist_ok=True)
        configured_key = os.getenv("ZIDANE_MASTER_KEY")
        if configured_key:
            self.crypto = Fernet(configured_key.encode())
        else:
            key_file = self.root / "master.key"
            if not key_file.exists():
                key_file.write_bytes(Fernet.generate_key())
                os.chmod(key_file, 0o600)
            self.crypto = Fernet(key_file.read_bytes())
        self.client: AsyncMongoClient[dict[str, Any]] = AsyncMongoClient(self.mongo_uri)
        self.db = self.client[self.mongo_db_name]
        self.redis = Redis.from_url(self.redis_url, decode_responses=True)

    async def start(self) -> None:
        await self.client.admin.command({"ping": 1})
        await self.redis.ping()
        await self._indexes()

    async def close(self) -> None:
        await self.redis.aclose()
        await self.client.close()

    async def _indexes(self) -> None:
        await self.db.users.create_index([("email", ASCENDING)], unique=True)
        await self.db.tokens.create_index(
            [("expires_at", ASCENDING)], expireAfterSeconds=0
        )
        await self.db.agent_keys.create_index([("digest", ASCENDING)], unique=True)
        await self.db.agent_keys.create_index([("user_id", ASCENDING)])
        await self.db.agent_sessions.create_index([("digest", ASCENDING)], unique=True)
        await self.db.agent_sessions.create_index(
            [("expires_at", ASCENDING)], expireAfterSeconds=0
        )
        await self.db.agents.create_index(
            [("user_id", ASCENDING), ("name", ASCENDING)], unique=True
        )
        # An agent removed from its account, so the process still running it cannot
        # register itself back with the key it holds (see delete_agent).
        await self.db.removed_agents.create_index(
            [("user_id", ASCENDING), ("name", ASCENDING)]
        )
        await self.db.agents.create_index(
            [("discord_binding.bot_id", ASCENDING)],
            unique=True,
            partialFilterExpression={"discord_binding.bot_id": {"$type": "string"}},
        )
        await self.db.skills.create_index(
            [("user_id", ASCENDING), ("name", ASCENDING)], unique=True
        )
        await self.db.config_maps.create_index(
            [("user_id", ASCENDING), ("name", ASCENDING)], unique=True
        )
        # A category is named by the skills that declare it; this row holds only the
        # visibility somebody set for it, so there is one per category at most.
        await self.db.skill_categories.create_index(
            [("user_id", ASCENDING), ("name", ASCENDING)], unique=True
        )
        await self.db.connectors.create_index(
            [("user_id", ASCENDING), ("name", ASCENDING)], unique=True
        )
        await self.db.skill_repositories.create_index(
            [("user_id", ASCENDING)], unique=True
        )
        await self.db.llm_auth_flows.create_index(
            [("expires_at", ASCENDING)], expireAfterSeconds=0
        )
        await self.db.llm_auth_flows.create_index(
            [("agent_id", ASCENDING), ("created", ASCENDING)]
        )
        await self.db.rooms.create_index(
            [("user_id", ASCENDING), ("is_default", ASCENDING)]
        )
        # An organization room is reached through its members and its agents, not its
        # owner: who can see it, and which rooms an agent has been added to.
        await self.db.rooms.create_index([("member_ids", ASCENDING)])
        await self.db.rooms.create_index([("agents.agent_id", ASCENDING)])
        await self.db.rooms.create_index([("org_id", ASCENDING)])
        # One default room per organization, whoever asks for it first. Personal default
        # rooms carry no `org_id` at all, so the filter leaves them out of this.
        await self.db.rooms.create_index(
            [("org_id", ASCENDING), ("is_default", ASCENDING)],
            unique=True,
            partialFilterExpression={"org_id": {"$type": "string"}, "is_default": True},
        )
        # The unique index is the rule that a person belongs to at most one organization:
        # a pending request counts, so nobody can wait on two at once.
        await self.db.org_memberships.create_index(
            [("user_id", ASCENDING)], unique=True
        )
        await self.db.org_memberships.create_index(
            [("org_id", ASCENDING), ("status", ASCENDING)]
        )
        await self.db.org_invites.create_index([("digest", ASCENDING)], unique=True)
        await self.db.org_invites.create_index([("org_id", ASCENDING)])
        await self.db.org_invites.create_index(
            [("expires_at", ASCENDING)], expireAfterSeconds=0
        )
        await self.db.messages.create_index(
            [("room_id", ASCENDING), ("created", ASCENDING)]
        )
        await self.db.messages.create_index(
            [("thread_id", ASCENDING), ("created", ASCENDING)]
        )
        await self.db.prompt_deliveries.create_index(
            [("agent_id", ASCENDING), ("status", ASCENDING), ("created", ASCENDING)]
        )
        await self.db.knowledge.create_index([("user_id", ASCENDING)])
        await self.db.knowledge.create_index([("parent_id", ASCENDING)])
        await self.db.knowledge_assets.create_index([("knowledge_id", ASCENDING)])
        await self.db.knowledge_assets.create_index([("user_id", ASCENDING)])
        await self.db.threads.create_index(
            [("agent_id", ASCENDING), ("last_activity", DESCENDING)]
        )
        await self.db.threads.create_index(
            [("parent_message_id", ASCENDING)], unique=True
        )
        await self.db.messages.create_index(
            [("agent_id", ASCENDING), ("thread_id", ASCENDING), ("created", ASCENDING)]
        )
        await self.db.chat_deliveries.create_index(
            [("trace_id", ASCENDING), ("created", ASCENDING)]
        )
        await self.db.chat_deliveries.create_index(
            [("agent_id", ASCENDING), ("status", ASCENDING)]
        )
        await self.db.chat_deliveries.create_index(
            [("agent_id", ASCENDING), ("created", DESCENDING)]
        )
        await self.db.agent_events.create_index(
            [("agent_id", ASCENDING), ("created", ASCENDING)]
        )
        # A live conversation polls its own events out of a feed that holds every other
        # conversation's too; without this the tail of one is a scan of them all.
        await self.db.agent_events.create_index(
            [
                ("agent_id", ASCENDING),
                ("event.conversation_id", ASCENDING),
                ("created", DESCENDING),
            ]
        )
        await self.db.agent_events.create_index(
            [("expires_at", ASCENDING)], expireAfterSeconds=0
        )
        await self.db.agent_metrics.create_index(
            [("agent_id", ASCENDING), ("created", ASCENDING)]
        )
        await self.db.agent_metrics.create_index(
            [("expires_at", ASCENDING)], expireAfterSeconds=0
        )
        await self.db.agent_logs.create_index(
            [("agent_id", ASCENDING), ("created", ASCENDING)]
        )
        await self.db.agent_logs.create_index(
            [("expires_at", ASCENDING)], expireAfterSeconds=0
        )
        await self.db.archives.create_index(
            [("user_id", ASCENDING), ("created", ASCENDING)]
        )

    async def find_one(
        self, collection: str, query: dict[str, Any]
    ) -> dict[str, Any] | None:
        query = {("_id" if key == "id" else key): value for key, value in query.items()}
        return _public(await self.db[collection].find_one(query))

    async def find_many(
        self,
        collection: str,
        query: dict[str, Any],
        *,
        sort: list[tuple[str, int]] | None = None,
        limit: int = 0,
        fields: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Documents matching `query`.

        `fields` names the only ones to read. A row can carry a base64 image or a whole
        skill, and a listing that needs a name should not drag that across the wire.
        """
        query = {("_id" if key == "id" else key): value for key, value in query.items()}
        projection = (
            {("_id" if name == "id" else name): 1 for name in fields}
            if fields
            else None
        )
        cursor = self.db[collection].find(query, projection)
        if sort:
            cursor = cursor.sort(sort)
        if limit:
            cursor = cursor.limit(limit)
        return [_public(item) async for item in cursor]

    async def group_count(
        self, collection: str, query: dict[str, Any], field: str
    ) -> dict[str, int]:
        """How many documents match, per distinct value of `field`.

        One round trip for a whole rail of counters: asking per conversation would be a
        query per room and per agent on every poll.
        """
        pipeline = [
            {"$match": query},
            {"$group": {"_id": f"${field}", "count": {"$sum": 1}}},
        ]
        cursor = await self.db[collection].aggregate(pipeline)
        return {row["_id"]: int(row["count"]) async for row in cursor if row["_id"]}

    async def group_max(
        self, collection: str, query: dict[str, Any], field: str, value: str
    ) -> dict[str, float]:
        """The largest `value` per distinct `field`, in one round trip."""
        pipeline = [
            {"$match": query},
            {"$group": {"_id": f"${field}", "newest": {"$max": f"${value}"}}},
        ]
        cursor = await self.db[collection].aggregate(pipeline)
        return {
            row["_id"]: float(row["newest"])
            async for row in cursor
            if row["_id"] and row["newest"] is not None
        }

    async def group_newest(
        self,
        collection: str,
        query: dict[str, Any],
        field: str,
        value: str,
        fields: list[str],
    ) -> dict[str, dict[str, Any]]:
        """The newest document per distinct `field`, projected to `fields`.

        What a conversation last had said in it, for every conversation at once: the
        alternative is a query per thread on a poll that runs every few seconds.
        """
        pipeline = [
            {"$match": query},
            {"$sort": {value: DESCENDING}},
            {
                "$group": {
                    "_id": f"${field}",
                    "newest": {"$first": {name: f"${name}" for name in fields}},
                }
            },
        ]
        cursor = await self.db[collection].aggregate(pipeline)
        return {row["_id"]: dict(row["newest"]) async for row in cursor if row["_id"]}

    async def read_marks(self, user_id: str) -> dict[str, int]:
        """How much of each conversation this person has read, on every screen they use.

        One document per person rather than one per conversation: the whole map is read
        on every poll of the rail, and a person has one of these, not thousands.
        """
        row = await self.db.read_marks.find_one({"_id": user_id})
        if not row:
            return {}
        return {key: int(value) for key, value in (row.get("marks") or {}).items()}

    async def seed_read_marks(self, user_id: str, marks: dict[str, int]) -> bool:
        """Write this person's first set of marks, and say whether it was written.

        `$setOnInsert` makes it the one atomic moment where a history that predates read
        tracking counts as read; a second caller racing it finds the document there and
        changes nothing.
        """
        result = await self.db.read_marks.update_one(
            {"_id": user_id},
            {"$setOnInsert": {"marks": marks}},
            upsert=True,
        )
        return result.upserted_id is not None

    async def mark_read(self, user_id: str, marks: dict[str, int]) -> None:
        """Raise this person's marks, never lower them.

        `$max` per key is what makes read state safe to write from several browsers at
        once: a tab holding a stale count cannot un-read what another one has read.
        """
        if not marks:
            return
        await self.db.read_marks.update_one(
            {"_id": user_id},
            {"$max": {f"marks.{key}": value for key, value in marks.items()}},
            upsert=True,
        )

    async def forget_read_marks(self, user_id: str, keys: list[str]) -> None:
        """Drop marks for conversations that no longer exist."""
        if not keys:
            return
        await self.db.read_marks.update_one(
            {"_id": user_id},
            {"$unset": {f"marks.{key}": "" for key in keys}},
        )

    async def insert(self, collection: str, document: dict[str, Any]) -> dict[str, Any]:
        payload = dict(document)
        payload["_id"] = payload.pop("id")
        await self.db[collection].insert_one(payload)
        return _public(payload)

    async def update(
        self,
        collection: str,
        record_id: str,
        fields: dict[str, Any],
        *,
        upsert: bool = False,
    ) -> None:
        await self.db[collection].update_one(
            {"_id": record_id}, {"$set": fields}, upsert=upsert
        )

    async def update_where(
        self, collection: str, query: dict[str, Any], operations: dict[str, Any]
    ) -> int:
        """Apply raw update operators (`$addToSet`, `$pull`, …) to every match."""
        query = {("_id" if key == "id" else key): value for key, value in query.items()}
        result = await self.db[collection].update_many(query, operations)
        return result.modified_count

    async def replace(self, collection: str, document: dict[str, Any]) -> None:
        payload = dict(document)
        payload["_id"] = payload.pop("id")
        await self.db[collection].replace_one(
            {"_id": payload["_id"]}, payload, upsert=True
        )

    async def delete(self, collection: str, record_id: str) -> None:
        await self.db[collection].delete_one({"_id": record_id})

    async def delete_many(self, collection: str, query: dict[str, Any]) -> int:
        query = {("_id" if key == "id" else key): value for key, value in query.items()}
        result = await self.db[collection].delete_many(query)
        return result.deleted_count

    async def consume(
        self, collection: str, query: dict[str, Any]
    ) -> dict[str, Any] | None:
        query = {("_id" if key == "id" else key): value for key, value in query.items()}
        return _public(await self.db[collection].find_one_and_delete(query))

    async def count(self, collection: str, query: dict[str, Any] | None = None) -> int:
        return await self.db[collection].count_documents(query or {})

    async def default_room(self, user_id: str, create_id: str, created: float) -> str:
        row = await self.find_one("rooms", {"user_id": user_id, "is_default": True})
        if row:
            return row["id"]
        await self.insert(
            "rooms",
            {
                "id": create_id,
                "user_id": user_id,
                "name": "All agents",
                "is_default": True,
                "created": created,
            },
        )
        return create_id
