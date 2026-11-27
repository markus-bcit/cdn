import os
import sqlite3
from contextlib import contextmanager
from typing import Iterator

from config import settings


def init_db() -> None:
    """Initialize SQLite database in WAL mode with chunks and delivery_log tables."""
    db_dir = os.path.dirname(settings.sqlite_db_path)
    if db_dir:
        os.makedirs(db_dir, exist_ok=True)

    with get_conn() as conn:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute(
            """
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
            """
            CREATE TABLE IF NOT EXISTS delivery_log (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp       DATETIME DEFAULT CURRENT_TIMESTAMP,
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
            "CREATE INDEX IF NOT EXISTS idx_chunks_cached_access ON chunks (is_cached, last_accessed);"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_delivery_log_ts ON delivery_log (timestamp);"
        )
        conn.commit()


@contextmanager
def get_conn() -> Iterator[sqlite3.Connection]:
    conn = sqlite3.connect(settings.sqlite_db_path, timeout=30.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()


def get_cached_chunk(chunk_id: str) -> sqlite3.Row | None:
    with get_conn() as conn:
        return conn.execute(
            "SELECT * FROM chunks WHERE chunk_id = ? AND is_cached = 1;",
            (chunk_id,),
        ).fetchone()


def record_cache_hit(chunk_id: str) -> None:
    with get_conn() as conn:
        conn.execute(
            """
            UPDATE chunks
            SET hit_count = hit_count + 1,
                last_accessed = CURRENT_TIMESTAMP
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
) -> None:
    with get_conn() as conn:
        conn.execute(
            """
            INSERT INTO chunks (
                chunk_id, video_id, segment_num, bitrate, file_size,
                is_cached, hit_count, last_accessed, cached_at
            )
            VALUES (?, ?, ?, ?, ?, 1, 1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            ON CONFLICT(chunk_id) DO UPDATE SET
                file_size = excluded.file_size,
                is_cached = 1,
                hit_count = chunks.hit_count + 1,
                last_accessed = CURRENT_TIMESTAMP,
                cached_at = CURRENT_TIMESTAMP;
            """,
            (chunk_id, video_id, segment_num, bitrate, file_size),
        )
        conn.commit()


def mark_evicted(chunk_id: str) -> None:
    with get_conn() as conn:
        conn.execute(
            "UPDATE chunks SET is_cached = 0 WHERE chunk_id = ?;",
            (chunk_id,),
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
            # - Early segments (0..3) get a large bonus
            # - Popular videos (sum of hit_count) get a retention boost
            # - Tail segments (>= 20) with low hits are penalized so abandoned tails evict first
            # - Recency acts as a tie-breaker
            rows = conn.execute(
                """
                WITH video_pop AS (
                    SELECT video_id, SUM(hit_count) AS total_hits
                    FROM chunks
                    GROUP BY video_id
                )
                SELECT
                    c.chunk_id,
                    c.file_size,
                    (
                        (CASE WHEN c.segment_num <= 3 THEN 50.0 ELSE 0.0 END)
                        + (COALESCE(vp.total_hits, 0) * 0.5)
                        + (c.hit_count * 2.0)
                        - (CASE WHEN c.segment_num >= 20 AND c.hit_count <= 1 THEN 30.0 ELSE 0.0 END)
                        - ((julianday('now') - julianday(COALESCE(c.last_accessed, c.cached_at))) * 86400.0 * 0.05)
                    ) AS retention_score
                FROM chunks c
                LEFT JOIN video_pop vp ON c.video_id = vp.video_id
                WHERE c.is_cached = 1
                  AND (? IS NULL OR c.chunk_id != ?)
                ORDER BY retention_score ASC, c.last_accessed ASC;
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
            """
            INSERT INTO delivery_log (
                client_id, chunk_id, video_id, segment_num, bitrate,
                is_cache_hit, latency_ms, bytes_served, eviction_policy
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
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


def get_stats_summary() -> dict:
    with get_conn() as conn:
        cache_row = conn.execute(
            "SELECT COUNT(*) AS cached_chunks, COALESCE(SUM(file_size), 0) AS cached_bytes FROM chunks WHERE is_cached = 1;"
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

    total_req = int(log_row["total_requests"])
    hits = int(log_row["cache_hits"])
    return {
        "eviction_policy": settings.eviction_policy,
        "cache_max_bytes": settings.cache_max_bytes,
        "cached_chunks": int(cache_row["cached_chunks"]),
        "cached_bytes": int(cache_row["cached_bytes"]),
        "total_requests": total_req,
        "cache_hits": hits,
        "hit_rate_pct": round(100.0 * hits / total_req, 2) if total_req else 0.0,
        "avg_latency_ms": round(float(log_row["avg_latency_ms"]), 2),
        "total_bytes_served": int(log_row["total_bytes_served"]),
        "backhaul_bytes": int(log_row["backhaul_bytes"]),
    }
