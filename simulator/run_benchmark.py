"""Controlled A/B benchmark runner for LRU vs. Video-Aware edge caching."""

import argparse
import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path
import shutil
import sqlite3

import httpx

from simulator.profiles import VIDEO_CATALOG, generate_diurnal_schedule
from simulator.simulate import run_simulation
from simulator.toxiproxy_setup import configure_toxiproxy

REPO_ROOT = Path(__file__).resolve().parent.parent
EDGE_DB_PATH = REPO_ROOT / "edge" / "data" / "edge.db"
OUTPUT_DIR = REPO_ROOT / "simulator" / "data"

DEFAULT_EDGE_URL = "http://localhost:8000"
TOXIPROXY_ORIGIN_URL = "http://toxiproxy:8081/media"
DIRECT_ORIGIN_URL = "http://origin:80/media"


def _verify_sqlite_snapshot(db_path: Path) -> dict:
    with sqlite3.connect(f"file:{db_path}?immutable=1", uri=True) as conn:
        deliveries = conn.execute("SELECT COUNT(*) FROM delivery_log;").fetchone()[0]
        origin_fetches = conn.execute("SELECT COUNT(*) FROM origin_fetches;").fetchone()[0]
        chunks = conn.execute("SELECT COUNT(*) FROM chunks;").fetchone()[0]
    return {
        "delivery_log_rows": deliveries,
        "origin_fetch_rows": origin_fetches,
        "chunks_rows": chunks,
    }


def _reset_edge(
    edge_url: str,
    policy: str,
    cache_max_bytes: int,
    origin_url: str,
    prefetch_enabled: bool = True,
) -> dict:
    with httpx.Client(base_url=edge_url, timeout=30.0) as client:
        resp = client.post(
            "/admin/reset",
            params={
                "policy": policy,
                "cache_max_bytes": cache_max_bytes,
                "prefetch_enabled": prefetch_enabled,
                "origin_url": origin_url,
            },
        )
        resp.raise_for_status()
        return resp.json()


def _checkpoint_edge(edge_url: str) -> dict:
    with httpx.Client(base_url=edge_url, timeout=30.0) as client:
        resp = client.post("/admin/checkpoint")
        resp.raise_for_status()
        return resp.json()["stats"]


async def run_experiment(args: argparse.Namespace) -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    cache_max_bytes = args.cache_mb * 1024 * 1024

    print(
        f"Configuring Toxiproxy ({args.latency_ms}ms ± {args.jitter_ms}ms)...",
        flush=True,
    )
    proxy_info = configure_toxiproxy(latency_ms=args.latency_ms, jitter_ms=args.jitter_ms)
    print(f"Toxiproxy active: {proxy_info['name']} ({proxy_info['listen']} -> {proxy_info['upstream']})", flush=True)

    sessions = generate_diurnal_schedule(
        duration_minutes=args.duration_min,
        seed=args.seed,
        session_scale=args.session_scale,
    )
    total_planned_segs = sum(s.target_segments for s in sessions)
    print(
        f"Schedule ready: {len(sessions)} sessions, {total_planned_segs} planned segment requests "
        f"across {args.duration_min} min (scale={24.0 * 60.0 / args.duration_min:.1f}x).",
        flush=True,
    )

    policies = ["lru", "video_aware"] if args.policy == "both" else [args.policy]
    manifest = {
        "seed": args.seed,
        "duration_minutes": args.duration_min,
        "session_scale": args.session_scale,
        "scale_factor": round(24.0 * 60.0 / args.duration_min, 4),
        "cache_max_bytes": cache_max_bytes,
        "toxiproxy_latency_ms": args.latency_ms,
        "toxiproxy_jitter_ms": args.jitter_ms,
        "video_catalog": VIDEO_CATALOG,
        "runs": {},
        "sessions": [s.to_dict() for s in sessions],
    }

    manifest_path = OUTPUT_DIR / "run_manifest.json"
    try:
        for policy in policies:
            print(f"\n=== Starting policy: {policy} ===", flush=True)
            _reset_edge(
                edge_url=args.edge_url,
                policy=policy,
                cache_max_bytes=cache_max_bytes,
                origin_url=TOXIPROXY_ORIGIN_URL,
                prefetch_enabled=True,
            )

            run_start_utc = datetime.now(timezone.utc).isoformat()
            sim_result = await run_simulation(
                sessions=sessions,
                duration_minutes=args.duration_min,
                edge_url=args.edge_url,
                concurrency=args.concurrency,
                pace_range=(args.pace_min, args.pace_max),
                seed=args.seed,
            )
            # Let any trailing background prefetch tasks settle before checkpointing
            await asyncio.sleep(3.0)
            run_end_utc = datetime.now(timezone.utc).isoformat()

            edge_stats = _checkpoint_edge(args.edge_url)
            snapshot_path = OUTPUT_DIR / f"edge_{policy}.db"
            shutil.copy2(EDGE_DB_PATH, snapshot_path)
            sqlite_counts = _verify_sqlite_snapshot(snapshot_path)

            manifest["runs"][policy] = {
                "run_start_utc": run_start_utc,
                "run_end_utc": run_end_utc,
                "client_summary": {
                    "requests": sim_result.requests,
                    "hits": sim_result.hits,
                    "misses": sim_result.misses,
                    "errors": sim_result.errors,
                    "elapsed_seconds": sim_result.elapsed_seconds,
                },
                "edge_stats": edge_stats,
                "sqlite_counts": sqlite_counts,
                "snapshot_file": str(snapshot_path.relative_to(REPO_ROOT)),
            }
            manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
            print(
                f"Saved {snapshot_path.name}: "
                f"hit_rate={edge_stats['hit_rate_pct']}% "
                f"avg_latency={edge_stats['avg_latency_ms']}ms "
                f"evicted={edge_stats['evicted_chunks']} "
                f"prefetches={edge_stats['prefetch_fetches']}",
                flush=True,
            )
    finally:
        if not args.keep_edge_state:
            _reset_edge(
                edge_url=args.edge_url,
                policy="lru",
                cache_max_bytes=200 * 1024 * 1024,
                origin_url=DIRECT_ORIGIN_URL,
                prefetch_enabled=True,
            )
            print("\nReset cdn-edge to clean LRU + direct origin for live demo.", flush=True)

    print(f"Wrote manifest: {manifest_path}", flush=True)

    _print_summary_table(manifest["runs"])


def _print_summary_table(runs: dict) -> None:
    print("\n--- A/B Benchmark Summary ---")
    header = (
        f"{'Policy':<13} {'Reqs':>7} {'Hit %':>7} {'Avg ms':>8} "
        f"{'Evicted':>8} {'Client BH MB':>13} {'Prefetch MB':>12} {'Total Origin MB':>16}"
    )
    print(header)
    print("-" * len(header))
    for policy, info in runs.items():
        s = info["edge_stats"]
        to_mb = lambda b: b / (1024 * 1024)
        print(
            f"{policy:<13} {s['total_requests']:>7} {s['hit_rate_pct']:>6.1f}% "
            f"{s['avg_latency_ms']:>8.2f} {s['evicted_chunks']:>8} "
            f"{to_mb(s['backhaul_bytes']):>12.2f} {to_mb(s['prefetch_bytes']):>11.2f} "
            f"{to_mb(s['total_origin_bytes']):>15.2f}"
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run 24-hour diurnal CDN A/B benchmark.")
    parser.add_argument("--duration-min", type=float, default=30.0, help="Minutes per policy run (default: 30)")
    parser.add_argument("--seed", type=int, default=42, help="Random seed (default: 42)")
    parser.add_argument("--session-scale", type=float, default=1.0, help="Multiplier on hourly session counts")
    parser.add_argument("--policy", choices=["both", "lru", "video_aware"], default="both")
    parser.add_argument("--concurrency", type=int, default=50, help="Max concurrent async sessions")
    parser.add_argument("--pace-min", type=float, default=1.0, help="Min seconds between segment requests")
    parser.add_argument("--pace-max", type=float, default=1.4, help="Max seconds between segment requests")
    parser.add_argument("--cache-mb", type=int, default=200, help="Edge cache disk quota in MiB")
    parser.add_argument("--latency-ms", type=int, default=120, help="Toxiproxy RTT latency in ms")
    parser.add_argument("--jitter-ms", type=int, default=30, help="Toxiproxy RTT jitter in ms")
    parser.add_argument("--edge-url", default=DEFAULT_EDGE_URL)
    parser.add_argument("--keep-edge-state", action="store_true", help="Do not reset edge after finishing")
    return parser.parse_args()


if __name__ == "__main__":
    asyncio.run(run_experiment(parse_args()))
