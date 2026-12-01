"""Interactive DuckDB Warehouse Analytics Dashboard & OLAP Explorer (COMP 8071)."""

import argparse
from contextlib import asynccontextmanager
from pathlib import Path
import re
import time

import duckdb
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
import uvicorn

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DB = REPO_ROOT / "warehouse" / "cdn_warehouse.duckdb"
DEFAULT_MANIFEST = REPO_ROOT / "simulator" / "data" / "run_manifest.json"
CHARTS_DIR = REPO_ROOT / "warehouse" / "charts"
QUERIES_PATH = REPO_ROOT / "warehouse" / "queries.sql"
HTML_PATH = Path(__file__).resolve().parent / "analytics.html"


@asynccontextmanager
async def lifespan(_: FastAPI):
    if not DEFAULT_DB.exists() and DEFAULT_MANIFEST.exists():
        from warehouse.etl import build_warehouse

        build_warehouse(manifest_path=DEFAULT_MANIFEST, duckdb_path=DEFAULT_DB)
    if DEFAULT_DB.exists() and not any(CHARTS_DIR.glob("*.png")):
        from warehouse.plots import generate_all_charts

        generate_all_charts(db_path=DEFAULT_DB, out_dir=CHARTS_DIR)
    yield


app = FastAPI(title="Edge CDN Data Warehouse — COMP 8071", lifespan=lifespan)
CHARTS_DIR.mkdir(parents=True, exist_ok=True)
app.mount("/charts", StaticFiles(directory=str(CHARTS_DIR)), name="charts")


class QueryRequest(BaseModel):
    sql: str
    limit: int = 300


def _get_con() -> duckdb.DuckDBPyConnection:
    return duckdb.connect(str(DEFAULT_DB), read_only=True)


def _parse_olap_presets() -> list[dict]:
    """Extract the 5 documented OLAP queries from warehouse/queries.sql."""
    titles = [
        ("Q1: Rollup by Policy, Video & Hour", "GROUP BY ROLLUP (eviction_policy, video_title, hour)"),
        ("Q2: Viewer Drop-Off Drilldown", "Unique viewers & retention % by video, bitrate tier & segment"),
        ("Q3: LRU vs. Video-Aware Experiment", "Hit rate, avg/P95 latency, client savings vs. origin prefetch"),
        ("Q4: Genre & Peak Window Breakdown", "Demand, hit rate & backhaul savings across Peak vs. Off-Peak"),
        ("Q5: Content Hit vs. Miss Hotspots", "Top hit and top miss video/bitrate combinations"),
    ]
    raw = QUERIES_PATH.read_text(encoding="utf-8")
    parts = [s.strip() for s in raw.split(";") if s.strip()]
    presets = []
    for idx, sql in enumerate(parts):
        # Strip leading comment header lines for clean editor display
        lines = [line for line in sql.splitlines() if not line.strip().startswith("--")]
        clean_sql = "\n".join(lines).strip()
        if not clean_sql:
            continue
        title, desc = titles[idx] if idx < len(titles) else (f"Query {idx + 1}", "")
        presets.append({"id": f"q{idx + 1}", "title": title, "description": desc, "sql": clean_sql})
    return presets


def _build_filters(
    policy: str,
    video_id: str,
    bitrate_tier: str,
    traffic_window: str,
) -> tuple[str, list]:
    clauses: list[str] = []
    params: list = []
    if policy in {"lru", "video_aware"}:
        clauses.append("f.eviction_policy = ?")
        params.append(policy)
    if video_id in {"bunny", "tears", "sintel"}:
        clauses.append("dc.video_id = ?")
        params.append(video_id)
    if bitrate_tier in {"low", "mid", "high"}:
        clauses.append("dc.bitrate_tier = ?")
        params.append(bitrate_tier)
    if traffic_window == "peak":
        clauses.append("dt.is_peak = 1")
    elif traffic_window == "offpeak":
        clauses.append("dt.is_peak = 0")
    where_sql = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    return where_sql, params


@app.get("/", response_class=HTMLResponse)
def index():
    return HTMLResponse(content=HTML_PATH.read_text(encoding="utf-8"))


@app.get("/api/overview")
def api_overview(
    policy: str = "all",
    video_id: str = "all",
    bitrate_tier: str = "all",
    traffic_window: str = "all",
):
    where_sql, params = _build_filters(policy, video_id, bitrate_tier, traffic_window)

    # Origin fetch filter omits client/window-independent policy mismatch nicely
    origin_clauses: list[str] = []
    origin_params: list = []
    if policy in {"lru", "video_aware"}:
        origin_clauses.append("fo.eviction_policy = ?")
        origin_params.append(policy)
    if video_id in {"bunny", "tears", "sintel"}:
        origin_clauses.append("dc.video_id = ?")
        origin_params.append(video_id)
    if bitrate_tier in {"low", "mid", "high"}:
        origin_clauses.append("dc.bitrate_tier = ?")
        origin_params.append(bitrate_tier)
    if traffic_window == "peak":
        origin_clauses.append("dt.is_peak = 1")
    elif traffic_window == "offpeak":
        origin_clauses.append("dt.is_peak = 0")
    origin_where = ("WHERE " + " AND ".join(origin_clauses)) if origin_clauses else ""

    with _get_con() as con:
        schema_counts = {
            t: con.execute(f"SELECT COUNT(*) FROM {t};").fetchone()[0]
            for t in ["dim_time", "dim_content", "dim_client", "fact_chunk_delivery", "fact_origin_fetch"]
        }

        policy_rows = con.execute(
            f"""
            WITH origin_agg AS (
                SELECT
                    fo.eviction_policy,
                    SUM(CASE WHEN fo.is_prefetch = 1 THEN 1 ELSE 0 END) AS prefetch_fetches,
                    ROUND(SUM(CASE WHEN fo.is_prefetch = 1 THEN fo.bytes_fetched ELSE 0 END) / 1048576.0, 2) AS prefetch_mb,
                    ROUND(SUM(fo.bytes_fetched) / 1048576.0, 2) AS total_origin_mb
                FROM fact_origin_fetch fo
                JOIN dim_content dc ON fo.content_key = dc.content_key
                JOIN dim_time dt ON fo.time_key = dt.time_key
                {origin_where}
                GROUP BY fo.eviction_policy
            )
            SELECT
                f.eviction_policy,
                COUNT(*) AS total_requests,
                SUM(f.is_cache_hit) AS cache_hits,
                COUNT(*) - SUM(f.is_cache_hit) AS cache_misses,
                ROUND(100.0 * SUM(f.is_cache_hit) / COUNT(*), 2) AS hit_rate_pct,
                ROUND(AVG(f.latency_ms), 2) AS avg_latency_ms,
                ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY f.latency_ms), 2) AS p95_latency_ms,
                ROUND(SUM(f.bytes_served) / 1048576.0, 2) AS total_served_mb,
                ROUND(SUM(f.backhaul_bytes) / 1048576.0, 2) AS client_backhaul_mb,
                ROUND((SUM(f.bytes_served) - SUM(f.backhaul_bytes)) / 1048576.0, 2) AS client_saved_mb,
                COALESCE(o.prefetch_fetches, 0) AS prefetch_fetches,
                COALESCE(o.prefetch_mb, 0.0) AS prefetch_mb,
                COALESCE(o.total_origin_mb, 0.0) AS total_origin_mb
            FROM fact_chunk_delivery f
            JOIN dim_content dc ON f.content_key = dc.content_key
            JOIN dim_time dt ON f.time_key = dt.time_key
            LEFT JOIN origin_agg o ON f.eviction_policy = o.eviction_policy
            {where_sql}
            GROUP BY f.eviction_policy, o.prefetch_fetches, o.prefetch_mb, o.total_origin_mb
            ORDER BY f.eviction_policy;
            """,
            origin_params + params,
        ).df().to_dict(orient="records")

        hourly_df = con.execute(
            f"""
            SELECT
                DATE_TRUNC('hour', dt.timestamp) AS hour_ts,
                MAX(dt.is_peak) AS is_peak,
                f.eviction_policy,
                COUNT(*) AS total_requests,
                SUM(f.is_cache_hit) AS cache_hits,
                ROUND(100.0 * SUM(f.is_cache_hit) / COUNT(*), 1) AS hit_rate_pct,
                ROUND(AVG(f.latency_ms), 1) AS avg_latency_ms,
                ROUND((SUM(f.bytes_served) - SUM(f.backhaul_bytes)) / 1048576.0, 2) AS saved_mb
            FROM fact_chunk_delivery f
            JOIN dim_content dc ON f.content_key = dc.content_key
            JOIN dim_time dt ON f.time_key = dt.time_key
            {where_sql}
            GROUP BY DATE_TRUNC('hour', dt.timestamp), f.eviction_policy
            ORDER BY hour_ts, f.eviction_policy;
            """,
            params,
        ).df()
        if not hourly_df.empty:
            base_ts = hourly_df["hour_ts"].min()
            hourly_df["rel_hour"] = ((hourly_df["hour_ts"] - base_ts).dt.total_seconds() / 3600.0).round().astype(int)
            hourly_df["hour_label"] = hourly_df["rel_hour"].map(
                lambda h: f"{h % 24:02d}:00" if h < 24 else f"+{h - 24:02d}:00"
            )
            hourly_df["hour_ts"] = hourly_df["hour_ts"].astype(str)
        hourly_rows = hourly_df.to_dict(orient="records")

        content_rows = con.execute(
            f"""
            SELECT
                f.eviction_policy,
                dc.video_id,
                dc.video_title,
                dc.genre,
                dc.bitrate,
                dc.bitrate_tier,
                COUNT(*) AS total_requests,
                SUM(f.is_cache_hit) AS cache_hits,
                COUNT(*) - SUM(f.is_cache_hit) AS cache_misses,
                ROUND(100.0 * SUM(f.is_cache_hit) / COUNT(*), 1) AS hit_rate_pct,
                ROUND(AVG(f.latency_ms), 1) AS avg_latency_ms,
                ROUND(SUM(f.backhaul_bytes) / 1048576.0, 2) AS backhaul_mb,
                ROUND((SUM(f.bytes_served) - SUM(f.backhaul_bytes)) / 1048576.0, 2) AS saved_mb
            FROM fact_chunk_delivery f
            JOIN dim_content dc ON f.content_key = dc.content_key
            JOIN dim_time dt ON f.time_key = dt.time_key
            {where_sql}
            GROUP BY f.eviction_policy, dc.video_id, dc.video_title, dc.genre, dc.bitrate, dc.bitrate_tier
            ORDER BY total_requests DESC, f.eviction_policy;
            """,
            params,
        ).df().to_dict(orient="records")

        genre_peak_rows = con.execute(
            f"""
            SELECT
                f.eviction_policy,
                dc.genre,
                dt.is_peak,
                CASE WHEN dt.is_peak = 1 THEN 'Peak (07–09, 17–22)' ELSE 'Off-Peak' END AS traffic_window,
                COUNT(*) AS requests,
                ROUND(100.0 * SUM(f.is_cache_hit) / COUNT(*), 1) AS hit_rate_pct,
                ROUND(AVG(f.latency_ms), 1) AS avg_latency_ms,
                ROUND((SUM(f.bytes_served) - SUM(f.backhaul_bytes)) / 1048576.0, 2) AS saved_mb
            FROM fact_chunk_delivery f
            JOIN dim_content dc ON f.content_key = dc.content_key
            JOIN dim_time dt ON f.time_key = dt.time_key
            {where_sql}
            GROUP BY f.eviction_policy, dc.genre, dt.is_peak
            ORDER BY f.eviction_policy, dt.is_peak DESC, requests DESC;
            """,
            params,
        ).df().to_dict(orient="records")

        # Viewer drop-off curves (policy-independent viewer sessions, using baseline or active policy)
        dropoff_policy = "lru" if policy == "all" else policy
        drop_clauses = ["f.eviction_policy = ?"]
        drop_params: list = [dropoff_policy]
        if video_id in {"bunny", "tears", "sintel"}:
            drop_clauses.append("dc.video_id = ?")
            drop_params.append(video_id)
        if bitrate_tier in {"low", "mid", "high"}:
            drop_clauses.append("dc.bitrate_tier = ?")
            drop_params.append(bitrate_tier)
        if traffic_window == "peak":
            drop_clauses.append("dt.is_peak = 1")
        elif traffic_window == "offpeak":
            drop_clauses.append("dt.is_peak = 0")
        drop_where = "WHERE " + " AND ".join(drop_clauses)

        dropoff_rows = con.execute(
            f"""
            WITH seg_viewers AS (
                SELECT
                    dc.video_id,
                    dc.video_title,
                    dc.bitrate_tier,
                    dc.segment_num,
                    COUNT(DISTINCT f.client_key) AS unique_viewers
                FROM fact_chunk_delivery f
                JOIN dim_content dc ON f.content_key = dc.content_key
                JOIN dim_time dt ON f.time_key = dt.time_key
                {drop_where}
                GROUP BY dc.video_id, dc.video_title, dc.bitrate_tier, dc.segment_num
            ),
            starts AS (
                SELECT video_id, bitrate_tier, unique_viewers AS start_viewers
                FROM seg_viewers
                WHERE segment_num = 0
            )
            SELECT
                s.video_id,
                s.video_title,
                s.bitrate_tier,
                s.segment_num,
                s.unique_viewers,
                ROUND(100.0 * s.unique_viewers / st.start_viewers, 1) AS retention_pct
            FROM seg_viewers s
            JOIN starts st ON s.video_id = st.video_id AND s.bitrate_tier = st.bitrate_tier
            ORDER BY s.video_id, s.bitrate_tier, s.segment_num;
            """,
            drop_params,
        ).df().to_dict(orient="records")

    charts = sorted(p.name for p in CHARTS_DIR.glob("*.png")) if CHARTS_DIR.exists() else []
    return {
        "schema_counts": schema_counts,
        "policy_summary": policy_rows,
        "hourly_series": hourly_rows,
        "content_breakdown": content_rows,
        "genre_peak": genre_peak_rows,
        "dropoff_curve": dropoff_rows,
        "charts": charts,
    }


@app.get("/api/olap/presets")
def api_olap_presets():
    return {"presets": _parse_olap_presets()}


@app.post("/api/olap/run")
def api_olap_run(req: QueryRequest):
    sql_clean = req.sql.strip().rstrip(";")
    if not sql_clean:
        raise HTTPException(status_code=400, detail="SQL query cannot be empty")
    if not re.match(r"^(SELECT|WITH)\b", sql_clean, flags=re.IGNORECASE):
        raise HTTPException(status_code=400, detail="Only read-only SELECT / WITH OLAP queries are allowed")
    if ";" in sql_clean:
        raise HTTPException(status_code=400, detail="Run one SQL statement at a time")

    limit = max(1, min(int(req.limit), 1500))
    t0 = time.perf_counter()
    try:
        with _get_con() as con:
            df = con.execute(sql_clean).df()
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    exec_ms = round((time.perf_counter() - t0) * 1000.0, 2)

    total_rows = len(df)
    preview = df.head(limit).copy()
    # Convert non-JSON-native values (timestamps/NaNs) cleanly
    for col in preview.columns:
        if str(preview[col].dtype).startswith("datetime"):
            preview[col] = preview[col].astype(str)
    preview = preview.where(preview.notna(), None)

    return {
        "columns": list(preview.columns),
        "rows": preview.to_dict(orient="records"),
        "total_rows": total_rows,
        "returned_rows": len(preview),
        "exec_ms": exec_ms,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Run COMP 8071 DuckDB Analytics Dashboard.")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8050)
    args = parser.parse_args()
    uvicorn.run(app, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
