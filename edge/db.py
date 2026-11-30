import os
import sqlite3
import threading
from contextlib import contextmanager
from typing import Iterator

from config import settings

# Sub-second UTC timestamp expression so rapid simulated requests preserve ordering.
_NOW_SQL = "strftime('%Y-%m-%d %H:%M:%f', 'now')"
_DB_LOCK = threading.RLock()
_CONN: sqlite3.Connection | None = None


def init_db() -> None:
    """Initialize SQLite database in WAL mode with chunks, delivery_log, and origin_fetches tables."""
    db_dir = os.path.dirname(settings.sqlite_db_path)
    if db_dir:
        os.makedirs(db_dir, exist_ok=True)

    with get_conn() as conn:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute(
            f"""
            CREATE TABLE IF NOT EXISTS chunks (
                chunk_id      TEXT PRIMARY KEY,
                video_id      TEXT NOT NULL,
                segment_num   INTEGER NOT NULL,
                bitrate       INTEGER NOT NULL,
                file_size     INTEGER NOT NULL,
                is_cached     INTEGER DEFAULT 0,
                hit_count     INTEGER DEFAULT 0,
                last_accessed DATETIME,
                cached_at     DATETIME
            );
            """
        )
        conn.execute(
            f"""
            CREATE TABLE IF NOT EXISTS delivery_log (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp       DATETIME DEFAULT ({_NOW_SQL}),
                client_id       TEXT NOT NULL,
                chunk_id        TEXT NOT NULL,
                video_id        TEXT NOT NULL,
                segment_num     INTEGER NOT NULL,
                bitrate         INTEGER NOT NULL,
                is_cache_hit    INTEGER NOT NULL,
                latency_ms      REAL NOT NULL,
                bytes_served    INTEGER NOT NULL,
                eviction_policy TEXT NOT NULL
            );
            """
        )
        conn.execute(
            f"""
            CREATE TABLE IF NOT EXISTS origin_fetches (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp       DATETIME DEFAULT ({_NOW_SQL}),
                chunk_id        TEXT NOT NULL,
                video_id        TEXT NOT NULL,
                segment_num     INTEGER NOT NULL,
                bitrate         INTEGER NOT NULL,
                bytes_fetched   INTEGER NOT NULL,
                is_prefetch     INTEGER NOT NULL,
                latency_ms      REAL NOT NULL,
                eviction_policy TEXT NOT NULL
            );
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_chunks_cached_access ON chunks (is_cached, last_accessed);"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_delivery_log_ts ON delivery_log (timestamp);"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_origin_fetches_policy ON origin_fetches (eviction_policy, is_prefetch);"
        )
        conn.commit()


@contextmanager
def get_conn() -> Iterator[sqlite3.Connection]:
    global _CONN
    with _DB_LOCK:
        if _CONN is None:
            _CONN = sqlite3.connect(
                settings.sqlite_db_path, timeout=30.0, check_same_thread=False
            )
            _CONN.row_factory = sqlite3.Row
            _CONN.execute("PRAGMA journal_mode=WAL;")
            _CONN.execute("PRAGMA synchronous=NORMAL;")
            _CONN.execute("PRAGMA busy_timeout=30000;")
        yield _CONN


def get_cached_chunk(chunk_id: str) -> sqlite3.Row | None:
    with get_conn() as conn:
        return conn.execute(
            "SELECT * FROM chunks WHERE chunk_id = ? AND is_cached = 1;",
            (chunk_id,),
        ).fetchone()


def record_cache_hit(chunk_id: str) -> None:
    with get_conn() as conn:
        conn.execute(
            f"""
            UPDATE chunks
            SET hit_count = hit_count + 1,
                last_accessed = {_NOW_SQL}
            WHERE chunk_id = ?;
            """,
            (chunk_id,),
        )
        conn.commit()


def upsert_cached_chunk(
    chunk_id: str,
    video_id: str,
    segment_num: int,
    bitrate: int,
    file_size: int,
    is_prefetch: bool = False,
) -> None:
    hit_increment = 0 if is_prefetch else 1
    with get_conn() as conn:
        conn.execute(
            f"""
            INSERT INTO chunks (
                chunk_id, video_id, segment_num, bitrate, file_size,
                is_cached, hit_count, last_accessed, cached_at
            )
            VALUES (?, ?, ?, ?, ?, 1, ?, {_NOW_SQL}, {_NOW_SQL})
            ON CONFLICT(chunk_id) DO UPDATE SET
                file_size = excluded.file_size,
                is_cached = 1,
                hit_count = chunks.hit_count + ?,
                last_accessed = {_NOW_SQL},
                cached_at = {_NOW_SQL};
            """,
            (chunk_id, video_id, segment_num, bitrate, file_size, hit_increment, hit_increment),
        )
        conn.commit()


def mark_evicted(chunk_id: str) -> None:
    mark_evicted_many([chunk_id])


def mark_evicted_many(chunk_ids: list[str]) -> None:
    if not chunk_ids:
        return
    with get_conn() as conn:
        conn.executemany(
            "UPDATE chunks SET is_cached = 0 WHERE chunk_id = ?;",
            [(cid,) for cid in chunk_ids],
        )
        conn.commit()


def get_total_cached_bytes() -> int:
    with get_conn() as conn:
        row = conn.execute(
            "SELECT COALESCE(SUM(file_size), 0) AS total FROM chunks WHERE is_cached = 1;"
        ).fetchone()
        return int(row["total"]) if row else 0


def get_eviction_candidates(policy: str, exclude_chunk_id: str | None = None) -> list[sqlite3.Row]:
    """Return cached chunks ordered from first-to-evict to last-to-evict."""
    with get_conn() as conn:
        if policy == "video_aware":
            # Score chunks so lower score = evicted sooner:
            # - Early segments (0..3) get a retention bonus
            # - Freshly cached/prefetched chunks get an 8s grace window so prefetches aren't evicted before use
            # - Video popularity and per-chunk hits are capped so one video never pins stale tails forever
            # - Cold tail segments (>= 20) outside the grace window are penalized to evict first
            rows = conn.execute(
                """
                WITH video_pop AS (
                    SELECT video_id, SUM(hit_count) AS total_hits
                    FROM chunks
                    GROUP BY video_id
                ),
                age_calc AS (
                    SELECT
                        c.chunk_id,
                        c.file_size,
                        c.segment_num,
                        c.hit_count,
                        c.last_accessed,
                        COALESCE(vp.total_hits, 0) AS video_hits,
                        MAX(
                            0.0,
                            (julianday('now') - julianday(COALESCE(c.last_accessed, c.cached_at))) * 86400.0
                        ) AS age_sec
                    FROM chunks c
                    LEFT JOIN video_pop vp ON c.video_id = vp.video_id
                    WHERE c.is_cached = 1
                      AND (? IS NULL OR c.chunk_id != ?)
                )
                SELECT
                    chunk_id,
                    file_size,
                    (
                        (CASE WHEN segment_num <= 3 THEN 45.0 ELSE 0.0 END)
                        + (CASE WHEN age_sec <= 8.0 THEN 40.0 ELSE 0.0 END)
                        + MIN(35.0, video_hits * 0.08)
                        + MIN(40.0, hit_count * 4.0)
                        - (CASE WHEN segment_num >= 20 AND hit_count <= 1 AND age_sec > 8.0 THEN 35.0 ELSE 0.0 END)
                        - (age_sec * 0.5)
                    ) AS retention_score
                FROM age_calc
                ORDER BY retention_score ASC, last_accessed ASC;
                """,
                (exclude_chunk_id, exclude_chunk_id),
            ).fetchall()
            return rows

        # Default: naive LRU (oldest last_accessed first)
        return conn.execute(
            """
            SELECT chunk_id, file_size
            FROM chunks
            WHERE is_cached = 1
              AND (? IS NULL OR chunk_id != ?)
            ORDER BY last_accessed ASC, cached_at ASC;
            """,
            (exclude_chunk_id, exclude_chunk_id),
        ).fetchall()


def log_delivery(
    client_id: str,
    chunk_id: str,
    video_id: str,
    segment_num: int,
    bitrate: int,
    is_cache_hit: int,
    latency_ms: float,
    bytes_served: int,
    eviction_policy: str,
) -> None:
    with get_conn() as conn:
        conn.execute(
            f"""
            INSERT INTO delivery_log (
                timestamp, client_id, chunk_id, video_id, segment_num, bitrate,
                is_cache_hit, latency_ms, bytes_served, eviction_policy
            )
            VALUES ({_NOW_SQL}, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                client_id,
                chunk_id,
                video_id,
                segment_num,
                bitrate,
                is_cache_hit,
                latency_ms,
                bytes_served,
                eviction_policy,
            ),
        )
        conn.commit()


def log_origin_fetch(
    chunk_id: str,
    video_id: str,
    segment_num: int,
    bitrate: int,
    bytes_fetched: int,
    is_prefetch: bool,
    latency_ms: float,
    eviction_policy: str,
) -> None:
    with get_conn() as conn:
        conn.execute(
            f"""
            INSERT INTO origin_fetches (
                timestamp, chunk_id, video_id, segment_num, bitrate,
                bytes_fetched, is_prefetch, latency_ms, eviction_policy
            )
            VALUES ({_NOW_SQL}, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                chunk_id,
                video_id,
                segment_num,
                bitrate,
                bytes_fetched,
                1 if is_prefetch else 0,
                latency_ms,
                eviction_policy,
            ),
        )
        conn.commit()


def reset_db() -> None:
    """Clear cached chunk metadata and telemetry logs for a clean experiment run."""
    with get_conn() as conn:
        conn.execute("DELETE FROM delivery_log;")
        conn.execute("DELETE FROM origin_fetches;")
        conn.execute("DELETE FROM chunks;")
        conn.execute("DELETE FROM sqlite_sequence WHERE name IN ('delivery_log', 'origin_fetches');")
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")


def checkpoint_wal() -> None:
    """Flush SQLite WAL frames into the main database file before host-side snapshots."""
    with get_conn() as conn:
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")


def get_stats_summary() -> dict:
    with get_conn() as conn:
        cache_row = conn.execute(
            """
            SELECT
                COUNT(*) AS cached_chunks,
                COALESCE(SUM(file_size), 0) AS cached_bytes
            FROM chunks
            WHERE is_cached = 1;
            """
        ).fetchone()
        evicted_row = conn.execute(
            "SELECT COUNT(*) AS evicted_chunks FROM chunks WHERE is_cached = 0;"
        ).fetchone()
        log_row = conn.execute(
            """
            SELECT
                COUNT(*) AS total_requests,
                COALESCE(SUM(is_cache_hit), 0) AS cache_hits,
                COALESCE(AVG(latency_ms), 0) AS avg_latency_ms,
                COALESCE(SUM(bytes_served), 0) AS total_bytes_served,
                COALESCE(SUM(CASE WHEN is_cache_hit = 0 THEN bytes_served ELSE 0 END), 0) AS backhaul_bytes
            FROM delivery_log;
            """
        ).fetchone()
        origin_row = conn.execute(
            """
            SELECT
                COUNT(*) AS origin_fetches,
                COALESCE(SUM(is_prefetch), 0) AS prefetch_fetches,
                COALESCE(SUM(CASE WHEN is_prefetch = 1 THEN bytes_fetched ELSE 0 END), 0) AS prefetch_bytes,
                COALESCE(SUM(bytes_fetched), 0) AS total_origin_bytes
            FROM origin_fetches;
            """
        ).fetchone()

    total_req = int(log_row["total_requests"])
    hits = int(log_row["cache_hits"])
    return {
        "eviction_policy": settings.eviction_policy,
        "prefetch_enabled": settings.prefetch_enabled,
        "cache_max_bytes": settings.cache_max_bytes,
        "cached_chunks": int(cache_row["cached_chunks"]),
        "cached_bytes": int(cache_row["cached_bytes"]),
        "evicted_chunks": int(evicted_row["evicted_chunks"]),
        "total_requests": total_req,
        "cache_hits": hits,
        "hit_rate_pct": round(100.0 * hits / total_req, 2) if total_req else 0.0,
        "avg_latency_ms": round(float(log_row["avg_latency_ms"]), 2),
        "total_bytes_served": int(log_row["total_bytes_served"]),
        "backhaul_bytes": int(log_row["backhaul_bytes"]),
        "origin_fetches": int(origin_row["origin_fetches"]),
        "prefetch_fetches": int(origin_row["prefetch_fetches"]),
        "prefetch_bytes": int(origin_row["prefetch_bytes"]),
        "total_origin_bytes": int(origin_row["total_origin_bytes"]),
    }


def get_content_breakdown() -> list[dict]:
    """Return hit/miss counts and bandwidth stats grouped by video_id and bitrate."""
    with get_conn() as conn:
        rows = conn.execute(
            """
            SELECT
                video_id,
                bitrate,
                COUNT(*) AS total_requests,
                COALESCE(SUM(is_cache_hit), 0) AS hits,
                COUNT(*) - COALESCE(SUM(is_cache_hit), 0) AS misses,
                ROUND(100.0 * COALESCE(SUM(is_cache_hit), 0) / COUNT(*), 1) AS hit_rate_pct,
                ROUND(COALESCE(AVG(latency_ms), 0), 2) AS avg_latency_ms,
                COALESCE(SUM(bytes_served), 0) AS bytes_served,
                COALESCE(SUM(CASE WHEN is_cache_hit = 0 THEN bytes_served ELSE 0 END), 0) AS backhaul_bytes
            FROM delivery_log
            GROUP BY video_id, bitrate
            ORDER BY total_requests DESC, video_id ASC, bitrate ASC;
            """
        ).fetchall()
    return [dict(r) for r in rows]


def get_segment_hit_miss() -> list[dict]:
    """Return per-video, per-segment hit and miss counts for edge visualization."""
    with get_conn() as conn:
        rows = conn.execute(
            """
            SELECT
                video_id,
                segment_num,
                COALESCE(SUM(is_cache_hit), 0) AS hits,
                COUNT(*) - COALESCE(SUM(is_cache_hit), 0) AS misses
            FROM delivery_log
            GROUP BY video_id, segment_num
            ORDER BY video_id ASC, segment_num ASC;
            """
        ).fetchall()
    return [dict(r) for r in rows]


def get_chunk_inventory(limit: int = 80) -> dict:
    """Return top cached chunks and most recently evicted chunks."""
    with get_conn() as conn:
        cached = conn.execute(
            """
            SELECT chunk_id, video_id, segment_num, bitrate, file_size,
                   hit_count, last_accessed, cached_at
            FROM chunks
            WHERE is_cached = 1
            ORDER BY hit_count DESC, last_accessed DESC
            LIMIT ?;
            """,
            (limit,),
        ).fetchall()
        evicted = conn.execute(
            """
            SELECT chunk_id, video_id, segment_num, bitrate, file_size,
                   hit_count, last_accessed, cached_at
            FROM chunks
            WHERE is_cached = 0
            ORDER BY last_accessed DESC
            LIMIT ?;
            """,
            (limit,),
        ).fetchall()
    return {
        "cached": [dict(r) for r in cached],
        "evicted": [dict(r) for r in evicted],
    }


def get_recent_deliveries(limit: int = 30) -> list[dict]:
    """Return the most recent delivery_log entries."""
    with get_conn() as conn:
        rows = conn.execute(
            """
            SELECT id, timestamp, client_id, chunk_id, video_id, segment_num,
                   bitrate, is_cache_hit, latency_ms, bytes_served, eviction_policy
            FROM delivery_log
            ORDER BY id DESC
            LIMIT ?;
            """,
            (limit,),
        ).fetchall()
    return [dict(r) for r in rows]
