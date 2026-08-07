"""Task log storage and live streaming.

Two separate concerns, deliberately not conflated:

* **Durable storage** — the `LogStore` protocol. Disk is the default; S3/GCS/Azure
  implementations satisfy the same interface (docs/design/07 §4).
* **Live tail** — the `LogBroadcaster`, an in-process fan-out that SSE clients subscribe
  to. In the multi-replica deployment this is backed by a Redis Stream so any replica can
  serve the tail; the interface here is the same either way.

Log content never touches MongoDB. That is structural, not incidental: modric's 16 MB
document cap is a real limit that a chatty build hits.
"""
from __future__ import annotations

import asyncio
import logging
import os
import re
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any, AsyncIterator, Protocol

logger = logging.getLogger("zidane.logstore")


@dataclass
class LogRef:
    store: str
    key: str
    bytes: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {"store": self.store, "key": self.key, "bytes": self.bytes}


@dataclass
class LogMatch:
    line_number: int
    line: str
    context_before: list[str]
    context_after: list[str]

    def to_dict(self) -> dict[str, Any]:
        return {"line_number": self.line_number, "line": self.line,
                "context_before": self.context_before, "context_after": self.context_after}


class LogStore(Protocol):
    async def append(self, execution_id: str, task_index: int, data: str) -> None: ...
    async def read(self, execution_id: str, task_index: int,
                   offset: int = 0, limit: int | None = None) -> str: ...
    async def tail(self, execution_id: str, task_index: int, max_bytes: int) -> str: ...
    async def search(self, execution_id: str, task_index: int, pattern: str,
                     context: int = 3, max_matches: int = 100) -> list[LogMatch]: ...
    async def finalize(self, execution_id: str, task_index: int) -> LogRef: ...
    async def delete_execution(self, execution_id: str) -> None: ...


class DiskLogStore:
    """`<root>/<execution_id>/<task_index>.log`, appended as the task streams."""

    name = "disk"

    def __init__(self, root: str | Path = "task_logs"):
        self._root = Path(root)
        self._root.mkdir(parents=True, exist_ok=True)
        self._locks: dict[str, asyncio.Lock] = {}

    def path_for(self, execution_id: str, task_index: int) -> Path:
        safe = re.sub(r"[^A-Za-z0-9_.-]", "_", execution_id)
        return self._root / safe / f"{task_index}.log"

    def _lock(self, key: str) -> asyncio.Lock:
        return self._locks.setdefault(key, asyncio.Lock())

    async def append(self, execution_id: str, task_index: int, data: str) -> None:
        if not data:
            return
        path = self.path_for(execution_id, task_index)
        async with self._lock(str(path)):
            await asyncio.to_thread(self._append_sync, path, data)

    @staticmethod
    def _append_sync(path: Path, data: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8", errors="replace") as handle:
            handle.write(data)

    async def read(self, execution_id: str, task_index: int,
                   offset: int = 0, limit: int | None = None) -> str:
        path = self.path_for(execution_id, task_index)
        if not path.exists():
            return ""
        return await asyncio.to_thread(self._read_sync, path, offset, limit)

    @staticmethod
    def _read_sync(path: Path, offset: int, limit: int | None) -> str:
        with path.open("r", encoding="utf-8", errors="replace") as handle:
            handle.seek(max(0, offset))
            return handle.read() if limit is None else handle.read(limit)

    async def tail(self, execution_id: str, task_index: int, max_bytes: int) -> str:
        path = self.path_for(execution_id, task_index)
        if not path.exists():
            return ""
        size = path.stat().st_size
        return await self.read(execution_id, task_index, offset=max(0, size - max_bytes))

    async def search(self, execution_id: str, task_index: int, pattern: str,
                     context: int = 3, max_matches: int = 100) -> list[LogMatch]:
        """Server-side grep. This is the triage primitive — it exists so nothing
        (the UI, the chat agent) ever needs to pull a whole log to find an error."""
        content = await self.read(execution_id, task_index)
        if not content:
            return []
        try:
            regex = re.compile(pattern, re.IGNORECASE)
        except re.error as exc:
            raise ValueError(f"invalid pattern: {exc}") from exc
        lines = content.splitlines()
        matches: list[LogMatch] = []
        for index, line in enumerate(lines):
            if regex.search(line):
                matches.append(LogMatch(
                    line_number=index + 1, line=line,
                    context_before=lines[max(0, index - context):index],
                    context_after=lines[index + 1:index + 1 + context]))
                if len(matches) >= max_matches:
                    break
        return matches

    async def finalize(self, execution_id: str, task_index: int) -> LogRef:
        path = self.path_for(execution_id, task_index)
        size = path.stat().st_size if path.exists() else 0
        return LogRef(store=self.name, key=str(path.relative_to(self._root)), bytes=size)

    async def delete_execution(self, execution_id: str) -> None:
        safe = re.sub(r"[^A-Za-z0-9_.-]", "_", execution_id)
        directory = self._root / safe
        if directory.exists():
            await asyncio.to_thread(shutil.rmtree, directory, True)

    async def purge_older_than(self, seconds: float) -> int:
        """Retention sweep. Returns the number of execution directories removed."""
        import time

        cutoff = time.time() - seconds
        removed = 0
        for entry in self._root.iterdir():
            if entry.is_dir() and entry.stat().st_mtime < cutoff:
                await asyncio.to_thread(shutil.rmtree, entry, True)
                removed += 1
        return removed


class LogBroadcaster:
    """Fan-out of live log chunks to SSE subscribers, keyed by task id.

    Slow consumers are dropped rather than allowed to apply backpressure to the agent
    socket: a browser tab that stops reading must never stall a build.
    """

    QUEUE_LIMIT = 512

    def __init__(self) -> None:
        self._subscribers: dict[str, set[asyncio.Queue]] = {}

    def subscribe(self, task_id: str) -> asyncio.Queue:
        queue: asyncio.Queue = asyncio.Queue(maxsize=self.QUEUE_LIMIT)
        self._subscribers.setdefault(task_id, set()).add(queue)
        return queue

    def unsubscribe(self, task_id: str, queue: asyncio.Queue) -> None:
        subscribers = self._subscribers.get(task_id)
        if not subscribers:
            return
        subscribers.discard(queue)
        if not subscribers:
            self._subscribers.pop(task_id, None)

    def publish(self, task_id: str, event: dict[str, Any]) -> None:
        for queue in list(self._subscribers.get(task_id, ())):
            try:
                queue.put_nowait(event)
            except asyncio.QueueFull:
                logger.debug("dropping log event for slow subscriber",
                             extra={"task_id": task_id})

    def close(self, task_id: str) -> None:
        self.publish(task_id, {"type": "end"})

    async def stream(self, task_id: str) -> AsyncIterator[dict[str, Any]]:
        queue = self.subscribe(task_id)
        try:
            while True:
                event = await queue.get()
                yield event
                if event.get("type") == "end":
                    return
        finally:
            self.unsubscribe(task_id, queue)


def build_log_store(kind: str, root: str, **options: Any) -> LogStore:
    """Construct the configured store.

    An unknown kind raises rather than falling back to disk: silently writing a
    production fleet's logs to a container filesystem loses them on the next restart,
    and the operator would have no signal that it happened.
    """
    kind = (kind or "disk").lower()
    if kind == "disk":
        return DiskLogStore(root)

    from app.core.object_logstore import AzureBlobLogStore, GCSLogStore, S3LogStore

    bucket = options.get("bucket", "")
    prefix = options.get("prefix", "zidane")
    if not bucket:
        raise ValueError(f"log store {kind!r} needs ZIDANE_LOG_BUCKET")
    if kind == "s3":
        return S3LogStore(bucket, prefix, region=options.get("region", ""),
                          endpoint_url=options.get("endpoint_url", ""), spool_dir=root)
    if kind == "gcs":
        return GCSLogStore(bucket, prefix, spool_dir=root)
    if kind in {"azure", "azure-blob"}:
        return AzureBlobLogStore(
            bucket, prefix, connection_string=options.get("connection_string", ""),
            spool_dir=root)
    raise ValueError(f"unknown log store {kind!r}; expected disk, s3, gcs or azure")


def default_log_root() -> str:
    return os.environ.get("ZIDANE_LOG_DIR", "task_logs")
