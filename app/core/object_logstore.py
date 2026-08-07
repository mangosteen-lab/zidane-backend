"""Object-storage log stores: S3, GCS and Azure Blob.

All three satisfy the same `LogStore` protocol as `DiskLogStore`, so nothing else in the
system knows where logs live.

Two decisions worth stating:

* **Writes are buffered and flushed in parts during the run**, not held until the end. A
  replica that dies mid-build must not take an hour of output with it.
* **A local spool file backs every task.** Object stores cannot append, so the spool is
  the append target and the object is refreshed from it; the spool also means `search`
  and ranged `read` do not pull the whole object back for every query.
"""
from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from typing import Any

from app.core.logstore import DiskLogStore, LogMatch, LogRef

logger = logging.getLogger("zidane.objectlogstore")

FLUSH_BYTES = 1024 * 1024      # ~1 MB parts
FLUSH_INTERVAL = 30.0


class _ObjectLogStore:
    """Shared machinery; subclasses implement `_put` and `_get`."""

    name = "object"

    def __init__(self, bucket: str, prefix: str = "zidane",
                 spool_dir: str | Path = "task_logs"):
        self._bucket = bucket
        self._prefix = prefix.strip("/")
        self._spool = DiskLogStore(spool_dir)
        self._pending: dict[str, int] = {}   # key -> bytes since last flush
        self._last_flush: dict[str, float] = {}
        self._lock = asyncio.Lock()

    def object_key(self, execution_id: str, task_index: int) -> str:
        return f"{self._prefix}/{execution_id}/{task_index}.log"

    # -- subclass hooks ---------------------------------------------------
    async def _put(self, key: str, content: str) -> None:  # pragma: no cover - abstract
        raise NotImplementedError

    async def _get(self, key: str) -> str:  # pragma: no cover - abstract
        raise NotImplementedError

    async def _delete_prefix(self, prefix: str) -> None:  # pragma: no cover - abstract
        raise NotImplementedError

    # -- LogStore ---------------------------------------------------------
    async def append(self, execution_id: str, task_index: int, data: str) -> None:
        if not data:
            return
        await self._spool.append(execution_id, task_index, data)
        key = self.object_key(execution_id, task_index)
        async with self._lock:
            self._pending[key] = self._pending.get(key, 0) + len(data)
            pending = self._pending[key]
        import time

        elapsed = time.time() - self._last_flush.get(key, 0.0)
        if pending >= FLUSH_BYTES or elapsed >= FLUSH_INTERVAL:
            await self._flush(execution_id, task_index)

    async def _flush(self, execution_id: str, task_index: int) -> None:
        import time

        key = self.object_key(execution_id, task_index)
        content = await self._spool.read(execution_id, task_index)
        try:
            await self._put(key, content)
        except Exception as exc:  # noqa: BLE001
            # A log-store outage must never fail a task; the spool keeps the bytes and
            # the next flush retries.
            logger.warning("log flush to %s failed: %s", key, exc)
            return
        async with self._lock:
            self._pending[key] = 0
        self._last_flush[key] = time.time()

    async def read(self, execution_id: str, task_index: int,
                   offset: int = 0, limit: int | None = None) -> str:
        local = await self._spool.read(execution_id, task_index, offset, limit)
        if local:
            return local
        # Cold read (another replica wrote it, or the spool has been reaped).
        try:
            content = await self._get(self.object_key(execution_id, task_index))
        except Exception as exc:  # noqa: BLE001
            logger.warning("log read failed: %s", exc)
            return ""
        content = content[offset:]
        return content[:limit] if limit is not None else content

    async def tail(self, execution_id: str, task_index: int, max_bytes: int) -> str:
        content = await self.read(execution_id, task_index)
        return content[-max_bytes:] if content else ""

    async def search(self, execution_id: str, task_index: int, pattern: str,
                     context: int = 3, max_matches: int = 100) -> list[LogMatch]:
        local = await self._spool.search(execution_id, task_index, pattern,
                                         context, max_matches)
        if local:
            return local
        import re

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
        await self._flush(execution_id, task_index)
        content = await self._spool.read(execution_id, task_index)
        return LogRef(store=self.name,
                      key=self.object_key(execution_id, task_index),
                      bytes=len(content.encode()))

    async def delete_execution(self, execution_id: str) -> None:
        await self._spool.delete_execution(execution_id)
        try:
            await self._delete_prefix(f"{self._prefix}/{execution_id}/")
        except Exception as exc:  # noqa: BLE001
            logger.warning("log delete failed for %s: %s", execution_id, exc)


class S3LogStore(_ObjectLogStore):
    name = "s3"

    def __init__(self, bucket: str, prefix: str = "zidane", region: str = "",
                 endpoint_url: str = "", spool_dir: str | Path = "task_logs"):
        super().__init__(bucket, prefix, spool_dir)
        self._region = region
        self._endpoint = endpoint_url
        self._client: Any = None

    def _s3(self) -> Any:
        if self._client is None:
            import boto3

            self._client = boto3.client(
                "s3", region_name=self._region or None,
                endpoint_url=self._endpoint or None)
        return self._client

    async def _put(self, key: str, content: str) -> None:
        await asyncio.to_thread(
            lambda: self._s3().put_object(Bucket=self._bucket, Key=key,
                                          Body=content.encode(),
                                          ContentType="text/plain; charset=utf-8"))

    async def _get(self, key: str) -> str:
        def fetch() -> str:
            response = self._s3().get_object(Bucket=self._bucket, Key=key)
            return response["Body"].read().decode("utf-8", errors="replace")

        return await asyncio.to_thread(fetch)

    async def _delete_prefix(self, prefix: str) -> None:
        def purge() -> None:
            client = self._s3()
            paginator = client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=self._bucket, Prefix=prefix):
                objects = [{"Key": o["Key"]} for o in page.get("Contents", [])]
                if objects:
                    client.delete_objects(Bucket=self._bucket,
                                          Delete={"Objects": objects})

        await asyncio.to_thread(purge)


class GCSLogStore(_ObjectLogStore):
    name = "gcs"

    def __init__(self, bucket: str, prefix: str = "zidane",
                 spool_dir: str | Path = "task_logs"):
        super().__init__(bucket, prefix, spool_dir)
        self._client: Any = None

    def _bucket_handle(self) -> Any:
        if self._client is None:
            from google.cloud import storage

            self._client = storage.Client()
        return self._client.bucket(self._bucket)

    async def _put(self, key: str, content: str) -> None:
        await asyncio.to_thread(
            lambda: self._bucket_handle().blob(key).upload_from_string(
                content, content_type="text/plain; charset=utf-8"))

    async def _get(self, key: str) -> str:
        return await asyncio.to_thread(
            lambda: self._bucket_handle().blob(key).download_as_text())

    async def _delete_prefix(self, prefix: str) -> None:
        def purge() -> None:
            handle = self._bucket_handle()
            for blob in self._client.list_blobs(handle, prefix=prefix):
                blob.delete()

        await asyncio.to_thread(purge)


class AzureBlobLogStore(_ObjectLogStore):
    name = "azure"

    def __init__(self, container: str, prefix: str = "zidane",
                 connection_string: str = "", spool_dir: str | Path = "task_logs"):
        super().__init__(container, prefix, spool_dir)
        self._connection_string = connection_string
        self._client: Any = None

    def _container(self) -> Any:
        if self._client is None:
            from azure.storage.blob import BlobServiceClient

            self._client = BlobServiceClient.from_connection_string(
                self._connection_string)
        return self._client.get_container_client(self._bucket)

    async def _put(self, key: str, content: str) -> None:
        await asyncio.to_thread(
            lambda: self._container().upload_blob(key, content.encode(),
                                                  overwrite=True))

    async def _get(self, key: str) -> str:
        def fetch() -> str:
            downloader = self._container().download_blob(key)
            return downloader.readall().decode("utf-8", errors="replace")

        return await asyncio.to_thread(fetch)

    async def _delete_prefix(self, prefix: str) -> None:
        def purge() -> None:
            client = self._container()
            for blob in client.list_blobs(name_starts_with=prefix):
                client.delete_blob(blob.name)

        await asyncio.to_thread(purge)
