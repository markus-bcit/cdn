"""ETL pipeline loading SQLite edge telemetry into the DuckDB Star Schema."""

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3

import duckdb
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_MANIFEST = REPO_ROOT / "simulator" / "data" / "run_manifest.json"
DEFAULT_SCHEMA = REPO_ROOT / "warehouse" / "schema.sql"
DEFAULT_DUCKDB = REPO_ROOT / "warehouse" / "cdn_warehouse.duckdb"

BASE_SIM_DAY = datetime(2026, 11, 30, 0, 0, 0)
PEAK_HOURS = {7, 8, 9, 17, 18, 19, 20, 21, 22}
BITRATE_TIER_MAP = {480: "low", 720: "mid", 1080: "high"}
SUSPEND_GAP_THRESHOLD_SEC = 300.0


def _parse_utc_naive(ts_str: str) -> datetime:
    dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def _normalize_active_timestamps(
    raw_timestamps: list[str],
    run_start_utc: str,
    scale_factor: float,
) -> list[datetime]:
    """Map real UTC timestamps into compressed 24h simulated timestamps, removing suspend gaps."""
    run_start = _parse_utc_naive(run_start_utc)
    if not raw_timestamps:
        return []

    parsed = [_parse_utc_naive(ts) for ts in raw_timestamps]
    cumulative_gap = 0.0
    prev = parsed[0]
    sim_times: list[datetime] = []

    for cur in parsed:
        delta = (cur - prev).total_seconds()
        if delta > SUSPEND_GAP_THRESHOLD_SEC:
            cumulative_gap += delta
        active_elapsed = max(0.0, (cur - run_start).total_seconds() - cumulative_gap)
        sim_dt = BASE_SIM_DAY + timedelta(seconds=active_elapsed * scale_factor)
        sim_times.append(sim_dt)
        prev = cur

    return sim_times


def _extract_sqlite_run(
    db_path: Path,
    run_info: dict,
    scale_factor: float,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Extract simulated delivery_log and origin_fetches rows with mapped simulated time."""
    with sqlite3.connect(f"file:{db_path}?immutable=1", uri=True) as conn:
        deliveries = pd.read_sql_query(
            """
            SELECT timestamp, client_id, chunk_id, video_id, segment_num, bitrate,
                   is_cache_hit, latency_ms, bytes_served, eviction_policy
            FROM delivery_log
            WHERE client_id LIKE 'sim_%'
            ORDER BY id ASC;
            """,
            conn,
        )
        origin_fetches = pd.read_sql_query(
            """
            SELECT timestamp, chunk_id, video_id, segment_num, bitrate,
                   bytes_fetched, is_prefetch, latency_ms, eviction_policy
            FROM origin_fetches
            ORDER BY id ASC;
            """,
            conn,
        )

    run_start = run_info["run_start_utc"]
    deliveries["sim_ts"] = _normalize_active_timestamps(
        deliveries["timestamp"].tolist(), run_start, scale_factor
    )
    origin_fetches["sim_ts"] = _normalize_active_timestamps(
        origin_fetches["timestamp"].tolist(), run_start, scale_factor
    )
    return deliveries, origin_fetches


def build_warehouse(
    manifest_path: Path = DEFAULT_MANIFEST,
    schema_path: Path = DEFAULT_SCHEMA,
    duckdb_path: Path = DEFAULT_DUCKDB,
) -> dict:
    """Run full Extract-Transform-Load from simulator snapshots into DuckDB."""
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    scale_factor = float(manifest["scale_factor"])
    catalog = manifest["video_catalog"]
    sessions = manifest["sessions"]

    delivery_frames: list[pd.DataFrame] = []
    origin_frames: list[pd.DataFrame] = []

    for policy, run_info in manifest["runs"].items():
        db_path = REPO_ROOT / run_info["snapshot_file"]
        d_df, o_df = _extract_sqlite_run(db_path, run_info, scale_factor)
        delivery_frames.append(d_df)
        origin_frames.append(o_df)

    all_deliveries = pd.concat(delivery_frames, ignore_index=True)
    all_origin = pd.concat(origin_frames, ignore_index=True)

    # Bucket timestamps to simulated minute for compact dim_time dimension
    all_deliveries["time_bucket"] = pd.to_datetime(all_deliveries["sim_ts"]).dt.floor("min")
    all_origin["time_bucket"] = pd.to_datetime(all_origin["sim_ts"]).dt.floor("min")

    unique_minutes = sorted(
        set(all_deliveries["time_bucket"]).union(set(all_origin["time_bucket"]))
    )
    dim_time_rows = []
    time_key_map: dict[pd.Timestamp, int] = {}
    for idx, ts in enumerate(unique_minutes, start=1):
        hour = int(ts.hour)
        minute = int(ts.minute)
        time_key_map[ts] = idx
        dim_time_rows.append(
            {
                "time_key": idx,
                "timestamp": ts.to_pydatetime(),
                "hour": hour,
                "minute": minute,
                "is_peak": 1 if hour in PEAK_HOURS else 0,
            }
        )
    dim_time_df = pd.DataFrame(dim_time_rows)

    # Build dim_content from union of chunk_ids across deliveries & origin fetches
    content_src = pd.concat(
        [
            all_deliveries[["chunk_id", "video_id", "segment_num", "bitrate"]],
            all_origin[["chunk_id", "video_id", "segment_num", "bitrate"]],
        ],
        ignore_index=True,
    ).drop_duplicates(subset=["chunk_id"]).sort_values(
        ["video_id", "bitrate", "segment_num"]
    )

    dim_content_rows = []
    content_key_map: dict[str, int] = {}
    for idx, row in enumerate(content_src.itertuples(index=False), start=1):
        info = catalog[row.video_id]
        content_key_map[row.chunk_id] = idx
        dim_content_rows.append(
            {
                "content_key": idx,
                "chunk_id": row.chunk_id,
                "video_id": row.video_id,
                "video_title": info["title"],
                "genre": info["genre"],
                "duration_sec": int(info["duration_sec"]),
                "segment_num": int(row.segment_num),
                "bitrate": int(row.bitrate),
                "bitrate_tier": BITRATE_TIER_MAP.get(int(row.bitrate), "unknown"),
            }
        )
    dim_content_df = pd.DataFrame(dim_content_rows)

    # Build dim_client from run_manifest sessions
    dim_client_rows = []
    client_key_map: dict[str, int] = {}
    for idx, sess in enumerate(sessions, start=1):
        cid = sess["client_id"]
        client_key_map[cid] = idx
        dim_client_rows.append(
            {
                "client_key": idx,
                "client_id": cid,
                "session_id": f"sess_{cid}",
                "sim_hour": int(sess["sim_hour"]),
            }
        )
    dim_client_df = pd.DataFrame(dim_client_rows)

    # Build fact_chunk_delivery
    fact_delivery_df = pd.DataFrame(
        {
            "delivery_id": range(1, len(all_deliveries) + 1),
            "time_key": all_deliveries["time_bucket"].map(time_key_map).astype("int64"),
            "content_key": all_deliveries["chunk_id"].map(content_key_map).astype("int64"),
            "client_key": all_deliveries["client_id"].map(client_key_map).astype("int64"),
            "eviction_policy": all_deliveries["eviction_policy"],
            "is_cache_hit": all_deliveries["is_cache_hit"].astype("int64"),
            "latency_ms": all_deliveries["latency_ms"].astype("float64"),
            "bytes_served": all_deliveries["bytes_served"].astype("int64"),
            "backhaul_bytes": (
                all_deliveries["bytes_served"] * (1 - all_deliveries["is_cache_hit"])
            ).astype("int64"),
        }
    )

    # Build fact_origin_fetch
    fact_origin_df = pd.DataFrame(
        {
            "fetch_id": range(1, len(all_origin) + 1),
            "time_key": all_origin["time_bucket"].map(time_key_map).astype("int64"),
            "content_key": all_origin["chunk_id"].map(content_key_map).astype("int64"),
            "eviction_policy": all_origin["eviction_policy"],
            "is_prefetch": all_origin["is_prefetch"].astype("int64"),
            "bytes_fetched": all_origin["bytes_fetched"].astype("int64"),
            "latency_ms": all_origin["latency_ms"].astype("float64"),
        }
    )

    duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    schema_sql = schema_path.read_text(encoding="utf-8")

    with duckdb.connect(str(duckdb_path)) as con:
        con.execute(schema_sql)
        con.execute("INSERT INTO dim_time SELECT * FROM dim_time_df;")
        con.execute("INSERT INTO dim_content SELECT * FROM dim_content_df;")
        con.execute("INSERT INTO dim_client SELECT * FROM dim_client_df;")
        con.execute("INSERT INTO fact_chunk_delivery SELECT * FROM fact_delivery_df;")
        con.execute("INSERT INTO fact_origin_fetch SELECT * FROM fact_origin_df;")

        counts = {
            "dim_time": con.execute("SELECT COUNT(*) FROM dim_time;").fetchone()[0],
            "dim_content": con.execute("SELECT COUNT(*) FROM dim_content;").fetchone()[0],
            "dim_client": con.execute("SELECT COUNT(*) FROM dim_client;").fetchone()[0],
            "fact_chunk_delivery": con.execute("SELECT COUNT(*) FROM fact_chunk_delivery;").fetchone()[0],
            "fact_origin_fetch": con.execute("SELECT COUNT(*) FROM fact_origin_fetch;").fetchone()[0],
        }

    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Load CDN telemetry into DuckDB Star Schema.")
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--schema", type=Path, default=DEFAULT_SCHEMA)
    parser.add_argument("--db", type=Path, default=DEFAULT_DUCKDB)
    args = parser.parse_args()

    counts = build_warehouse(args.manifest, args.schema, args.db)
    print(f"Loaded DuckDB warehouse at {args.db}:")
    for table, count in counts.items():
        print(f"  {table:<22} {count:>7} rows")


if __name__ == "__main__":
    main()
