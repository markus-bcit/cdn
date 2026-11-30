"""Async HLS client traffic simulator executing a scheduled diurnal workload."""

import asyncio
import random
import time
from dataclasses import dataclass

import httpx

from simulator.profiles import SessionSpec


@dataclass
class SimulationResult:
    requests: int
    hits: int
    misses: int
    errors: int
    bytes_received: int
    elapsed_seconds: float


async def _run_session(
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
    session: SessionSpec,
    run_t0: float,
    pace_range: tuple[float, float],
    seed_offset: int,
    counters: dict,
) -> None:
    wait_s = (run_t0 + session.offset_seconds) - time.monotonic()
    if wait_s > 0:
        await asyncio.sleep(wait_s)

    rng = random.Random(hash((session.client_id, seed_offset)))
    headers = {"X-Client-Id": session.client_id}

    async with sem:
        try:
            playlist_resp = await client.get(
                f"/hls/{session.video_id}/{session.bitrate}/index.m3u8",
                headers=headers,
            )
            playlist_resp.raise_for_status()
        except Exception:
            counters["errors"] += 1
            return

        for seg_idx in range(session.target_segments):
            seg_name = f"seg_{seg_idx:03d}.ts"
            try:
                resp = await client.get(
                    f"/hls/{session.video_id}/{session.bitrate}/{seg_name}",
                    headers=headers,
                )
                resp.raise_for_status()
                counters["requests"] += 1
                counters["bytes_received"] += len(resp.content)
                if resp.headers.get("X-Cache") == "HIT":
                    counters["hits"] += 1
                else:
                    counters["misses"] += 1
            except Exception:
                counters["errors"] += 1

            if seg_idx + 1 < session.target_segments:
                await asyncio.sleep(rng.uniform(*pace_range))


async def _report_progress(
    duration_minutes: float,
    run_t0: float,
    counters: dict,
    stop_event: asyncio.Event,
) -> None:
    hour_step_s = (duration_minutes * 60.0) / 24.0
    next_sim_hour = 1
    while not stop_event.is_set() and next_sim_hour <= 24:
        target_t = run_t0 + next_sim_hour * hour_step_s
        sleep_s = target_t - time.monotonic()
        if sleep_s > 0:
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=sleep_s)
                break
            except TimeoutError:
                pass
        reqs = counters["requests"]
        hit_pct = (100.0 * counters["hits"] / reqs) if reqs else 0.0
        elapsed = time.monotonic() - run_t0
        print(
            f"  [Sim {next_sim_hour:02d}:00 | Real {elapsed:6.1f}s] "
            f"reqs={reqs} hits={counters['hits']} ({hit_pct:.1f}%) "
            f"misses={counters['misses']} errs={counters['errors']}",
            flush=True,
        )
        next_sim_hour += 1


async def run_simulation(
    sessions: list[SessionSpec],
    duration_minutes: float,
    edge_url: str = "http://localhost:8000",
    concurrency: int = 50,
    pace_range: tuple[float, float] = (1.0, 1.4),
    seed: int = 42,
) -> SimulationResult:
    """Replay all scheduled sessions against `edge_url` and return client metrics."""
    counters = {"requests": 0, "hits": 0, "misses": 0, "errors": 0, "bytes_received": 0}
    sem = asyncio.Semaphore(concurrency)
    limits = httpx.Limits(
        max_connections=concurrency + 20,
        max_keepalive_connections=concurrency + 10,
    )
    run_t0 = time.monotonic()
    stop_event = asyncio.Event()

    async with httpx.AsyncClient(base_url=edge_url, timeout=60.0, limits=limits) as client:
        reporter = asyncio.create_task(
            _report_progress(duration_minutes, run_t0, counters, stop_event)
        )
        tasks = [
            asyncio.create_task(
                _run_session(client, sem, sess, run_t0, pace_range, seed, counters)
            )
            for sess in sessions
        ]
        await asyncio.gather(*tasks)
        stop_event.set()
        await reporter

    return SimulationResult(
        requests=counters["requests"],
        hits=counters["hits"],
        misses=counters["misses"],
        errors=counters["errors"],
        bytes_received=counters["bytes_received"],
        elapsed_seconds=round(time.monotonic() - run_t0, 2),
    )
