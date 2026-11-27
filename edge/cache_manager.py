import asyncio
import os
import re
from pathlib import Path

import aiofiles
import httpx

import db
from config import settings

SEGMENT_RE = re.compile(r"^seg_(\d+)\.ts$")
BITRATE_RE = re.compile(r"(\d+)")


def parse_bitrate(bitrate_str: str) -> int:
    match = BITRATE_RE.search(bitrate_str)
    return int(match.group(1)) if match else 0


def parse_segment_num(filename: str) -> int | None:
    match = SEGMENT_RE.match(filename)
    return int(match.group(1)) if match else None


class CacheManager:
    def __init__(self) -> None:
        self._chunk_locks: dict[str, asyncio.Lock] = {}
        self._evict_lock = asyncio.Lock()
        self._prefetch_tasks: set[asyncio.Task] = set()
        os.makedirs(settings.cache_dir, exist_ok=True)

    def _get_lock(self, chunk_id: str) -> asyncio.Lock:
        lock = self._chunk_locks.get(chunk_id)
        if lock is None:
            lock = asyncio.Lock()
            self._chunk_locks[chunk_id] = lock
        return lock

    def _local_path(self, chunk_id: str) -> Path:
        return Path(settings.cache_dir) / chunk_id

    async def _enforce_quota(self, incoming_bytes: int, exclude_chunk_id: str | None = None) -> None:
        async with self._evict_lock:
            current_bytes = db.get_total_cached_bytes()
            if current_bytes + incoming_bytes <= settings.cache_max_bytes:
                return

            candidates = db.get_eviction_candidates(
                settings.eviction_policy, exclude_chunk_id=exclude_chunk_id
            )
            for row in candidates:
                if current_bytes + incoming_bytes <= settings.cache_max_bytes:
                    break
                victim_id = row["chunk_id"]
                victim_size = int(row["file_size"])
                victim_path = self._local_path(victim_id)
                try:
                    if victim_path.exists():
                        victim_path.unlink()
                except OSError:
                    pass
                db.mark_evicted(victim_id)
                current_bytes -= victim_size

    async def get_or_fetch_segment(
        self,
        http_client: httpx.AsyncClient,
        video_id: str,
        bitrate_str: str,
        filename: str,
    ) -> tuple[bytes, bool]:
        """Return (segment_bytes, is_cache_hit) for a .ts segment."""
        chunk_id = f"{video_id}/{bitrate_str}/{filename}"
        local_path = self._local_path(chunk_id)
        segment_num = parse_segment_num(filename) or 0
        bitrate = parse_bitrate(bitrate_str)

        async with self._get_lock(chunk_id):
            cached = db.get_cached_chunk(chunk_id)
            if cached is not None and local_path.exists():
                async with aiofiles.open(local_path, "rb") as f:
                    data = await f.read()
                db.record_cache_hit(chunk_id)
                self._maybe_schedule_prefetch(http_client, video_id, bitrate_str, segment_num)
                return data, True

            origin_url = f"{settings.origin_url}/{chunk_id}"
            resp = await http_client.get(origin_url)
            resp.raise_for_status()
            data = resp.content
            file_size = len(data)

            await self._enforce_quota(file_size, exclude_chunk_id=chunk_id)

            local_path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = local_path.with_suffix(".tmp")
            async with aiofiles.open(tmp_path, "wb") as f:
                await f.write(data)
            os.replace(tmp_path, local_path)

            db.upsert_cached_chunk(chunk_id, video_id, segment_num, bitrate, file_size)
            self._maybe_schedule_prefetch(http_client, video_id, bitrate_str, segment_num)
            return data, False

    def _maybe_schedule_prefetch(
        self,
        http_client: httpx.AsyncClient,
        video_id: str,
        bitrate_str: str,
        segment_num: int,
    ) -> None:
        if settings.eviction_policy != "video_aware" or not settings.prefetch_enabled:
            return

        next_filename = f"seg_{segment_num + 1:03d}.ts"
        next_chunk_id = f"{video_id}/{bitrate_str}/{next_filename}"
        if db.get_cached_chunk(next_chunk_id) is not None:
            return

        task = asyncio.create_task(
            self._prefetch_segment(http_client, video_id, bitrate_str, next_filename)
        )
        self._prefetch_tasks.add(task)
        task.add_done_callback(self._prefetch_tasks.discard)

    async def _prefetch_segment(
        self,
        http_client: httpx.AsyncClient,
        video_id: str,
        bitrate_str: str,
        filename: str,
    ) -> None:
        chunk_id = f"{video_id}/{bitrate_str}/{filename}"
        local_path = self._local_path(chunk_id)
        segment_num = parse_segment_num(filename) or 0
        bitrate = parse_bitrate(bitrate_str)

        try:
            async with self._get_lock(chunk_id):
                if db.get_cached_chunk(chunk_id) is not None and local_path.exists():
                    return
                resp = await http_client.get(f"{settings.origin_url}/{chunk_id}")
                if resp.status_code != 200:
                    return
                data = resp.content
                file_size = len(data)
                await self._enforce_quota(file_size, exclude_chunk_id=chunk_id)
                local_path.parent.mkdir(parents=True, exist_ok=True)
                tmp_path = local_path.with_suffix(".tmp")
                async with aiofiles.open(tmp_path, "wb") as f:
                    await f.write(data)
                os.replace(tmp_path, local_path)
                db.upsert_cached_chunk(chunk_id, video_id, segment_num, bitrate, file_size)
        except Exception:
            # Prefetch is best-effort; ignore origin 404s at end of stream or transient errors
            pass
