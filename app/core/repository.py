"""Base repository with a Mongo path and an in-memory fallback.

Every concrete repository subclasses this rather than re-implementing the
`if self._mongo_db is None` branch, which in modric is duplicated in a dozen places and
drifts. The in-memory query support is deliberately minimal — equality, `$in`, and `$ne`
— because that is all the callers use; anything richer belongs in a Mongo-only code path
with an explicit guard.
"""
from __future__ import annotations

import copy
from dataclasses import asdict, is_dataclass
from typing import Any, Callable, Generic, Iterable, TypeVar

T = TypeVar("T")


class Repository(Generic[T]):
    collection: str = ""
    key_field: str = ""

    def __init__(self, mongo_db: Any | None = None):
        self._mongo_db = mongo_db
        self._mem: dict[str, dict[str, Any]] = {}

    # -- subclass hooks ---------------------------------------------------
    def _decode(self, data: dict[str, Any]) -> T:  # pragma: no cover - abstract
        raise NotImplementedError

    def _encode(self, record: T) -> dict[str, Any]:
        if is_dataclass(record):
            return asdict(record)  # type: ignore[arg-type]
        raise NotImplementedError("override _encode for non-dataclass records")

    # -- crud -------------------------------------------------------------
    async def save(self, record: T) -> T:
        data = self._encode(record)
        key = data[self.key_field]
        if self._mongo_db is not None:
            await self._collection().update_one(
                {self.key_field: key}, {"$set": data}, upsert=True)
        self._mem[key] = copy.deepcopy(data)
        return record

    async def get(self, key: str) -> T | None:
        if self._mongo_db is not None:
            data = await self._collection().find_one({self.key_field: key})
            return self._decode(data) if data else None
        data = self._mem.get(key)
        return self._decode(copy.deepcopy(data)) if data else None

    async def find_one(self, query: dict[str, Any]) -> T | None:
        if self._mongo_db is not None:
            data = await self._collection().find_one(query)
            return self._decode(data) if data else None
        for data in self._mem.values():
            if _matches(data, query):
                return self._decode(copy.deepcopy(data))
        return None

    async def find(self, query: dict[str, Any] | None = None,
                   sort_key: Callable[[T], Any] | None = None,
                   reverse: bool = False, limit: int | None = None) -> list[T]:
        query = query or {}
        if self._mongo_db is not None:
            cursor = self._collection().find(query)
            records = [self._decode(d) async for d in cursor]
        else:
            records = [self._decode(copy.deepcopy(d))
                       for d in self._mem.values() if _matches(d, query)]
        if sort_key is not None:
            records.sort(key=sort_key, reverse=reverse)
        return records[:limit] if limit is not None else records

    async def delete(self, key: str) -> bool:
        existed = self._mem.pop(key, None) is not None
        if self._mongo_db is not None:
            result = await self._collection().delete_one({self.key_field: key})
            return result.deleted_count > 0
        return existed

    async def delete_many(self, query: dict[str, Any]) -> int:
        """Delete every matching record. Returns the count.

        A retention sweep over months of rows must not be a per-record round trip, so
        the Mongo path uses one `delete_many` rather than a loop of `delete_one`.
        """
        if self._mongo_db is not None:
            result = await self._collection().delete_many(query)
            removed = result.deleted_count
        else:
            removed = 0
        doomed = [key for key, data in self._mem.items() if _matches(data, query)]
        for key in doomed:
            self._mem.pop(key, None)
        return max(removed, len(doomed))

    async def count(self, query: dict[str, Any] | None = None) -> int:
        query = query or {}
        if self._mongo_db is not None:
            return await self._collection().count_documents(query)
        return sum(1 for d in self._mem.values() if _matches(d, query))

    def _collection(self) -> Any:
        return self._mongo_db[self.collection]


def _matches(doc: dict[str, Any], query: dict[str, Any]) -> bool:
    for field, expected in query.items():
        actual = _dig(doc, field)
        if isinstance(expected, dict):
            if "$in" in expected and actual not in expected["$in"]:
                return False
            if "$ne" in expected and actual == expected["$ne"]:
                return False
            if "$nin" in expected and actual in expected["$nin"]:
                return False
            if "$gte" in expected and not (actual is not None and actual >= expected["$gte"]):
                return False
            if "$lte" in expected and not (actual is not None and actual <= expected["$lte"]):
                return False
        elif actual != expected:
            return False
    return True


def _dig(doc: dict[str, Any], dotted: str) -> Any:
    node: Any = doc
    for part in dotted.split("."):
        if not isinstance(node, dict):
            return None
        node = node.get(part)
    return node


def first(items: Iterable[T]) -> T | None:
    for item in items:
        return item
    return None
