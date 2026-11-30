import time
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import HTMLResponse, RedirectResponse

import db
from cache_manager import CacheManager, parse_bitrate, parse_segment_num
from config import settings, validate_policy

cache_manager = CacheManager()
http_client: httpx.AsyncClient | None = None


@asynccontextmanager
async def lifespan(_: FastAPI):
    global http_client
    db.init_db()
    http_client = httpx.AsyncClient(timeout=30.0)
    try:
        yield
    finally:
        await http_client.aclose()


app = FastAPI(title="Edge Cache Proxy", lifespan=lifespan)


def _validate_path_parts(*parts: str) -> None:
    for part in parts:
        if not part or ".." in part or "/" in part or "\\" in part:
            raise HTTPException(status_code=400, detail="Invalid HLS path component")


@app.get("/")
def root():
    return RedirectResponse(url="/dashboard")


@app.get("/dashboard", response_class=HTMLResponse)
def dashboard():
    html_path = Path(__file__).resolve().parent / "dashboard.html"
    return HTMLResponse(content=html_path.read_text(encoding="utf-8"))


@app.get("/health")
def health():
    return {
        "status": "healthy",
        "policy": settings.eviction_policy,
        "prefetch_enabled": settings.prefetch_enabled,
        "cache_max_bytes": settings.cache_max_bytes,
        "origin_url": settings.origin_url,
    }


@app.get("/stats")
def stats():
    return db.get_stats_summary()


@app.get("/admin/overview")
def admin_overview(inventory_limit: int = 80, recent_limit: int = 30):
    return {
        "origin_url": settings.origin_url,
        "stats": db.get_stats_summary(),
        "content_breakdown": db.get_content_breakdown(),
        "segment_stats": db.get_segment_hit_miss(),
        "inventory": db.get_chunk_inventory(limit=inventory_limit),
        "recent_deliveries": db.get_recent_deliveries(limit=recent_limit),
    }


ALLOWED_ORIGIN_URLS = {
    "http://origin:80/media",
    "http://toxiproxy:8081/media",
}


@app.post("/admin/reset")
async def admin_reset(
    policy: str | None = None,
    cache_max_bytes: int | None = None,
    prefetch_enabled: bool | None = None,
    origin_url: str | None = None,
):
    if policy is not None:
        try:
            settings.eviction_policy = validate_policy(policy)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
    if cache_max_bytes is not None:
        if cache_max_bytes <= 0:
            raise HTTPException(status_code=400, detail="cache_max_bytes must be positive")
        settings.cache_max_bytes = cache_max_bytes
    if prefetch_enabled is not None:
        settings.prefetch_enabled = prefetch_enabled
    if origin_url is not None:
        normalized_origin = origin_url.rstrip("/")
        if normalized_origin not in ALLOWED_ORIGIN_URLS:
            raise HTTPException(
                status_code=400,
                detail=f"Unsupported origin_url '{origin_url}'. Allowed: {sorted(ALLOWED_ORIGIN_URLS)}",
            )
        settings.origin_url = normalized_origin

    await cache_manager.reset()
    return {
        "status": "reset",
        "policy": settings.eviction_policy,
        "cache_max_bytes": settings.cache_max_bytes,
        "prefetch_enabled": settings.prefetch_enabled,
        "origin_url": settings.origin_url,
    }


@app.post("/admin/checkpoint")
def admin_checkpoint():
    db.checkpoint_wal()
    return {"status": "checkpointed", "stats": db.get_stats_summary()}


@app.get("/hls/{video_id}/{bitrate}/{filename}")
async def serve_hls(
    video_id: str,
    bitrate: str,
    filename: str,
    request: Request,
    client_id: str | None = None,
):
    if http_client is None:
        raise HTTPException(status_code=503, detail="Proxy not initialized")

    _validate_path_parts(video_id, bitrate, filename)

    resolved_client = (
        client_id
        or request.headers.get("X-Client-Id")
        or (request.client.host if request.client else "unknown")
    )

    # Playlists (.m3u8) are small metadata files; proxy directly without evicting .ts chunks
    if filename.endswith(".m3u8"):
        origin_url = f"{settings.origin_url}/{video_id}/{bitrate}/{filename}"
        try:
            resp = await http_client.get(origin_url)
            resp.raise_for_status()
        except httpx.HTTPStatusError as exc:
            raise HTTPException(status_code=exc.response.status_code, detail="Origin error") from exc
        except httpx.RequestError as exc:
            raise HTTPException(status_code=502, detail="Origin unreachable") from exc

        return Response(
            content=resp.content,
            media_type="application/vnd.apple.mpegurl",
            headers={
                "X-Cache": "BYPASS",
                "Cache-Control": "no-store",
            },
        )

    if not filename.endswith(".ts"):
        raise HTTPException(status_code=400, detail="Unsupported HLS file type")

    start = time.perf_counter()
    try:
        data, is_hit = await cache_manager.get_or_fetch_segment(
            http_client=http_client,
            video_id=video_id,
            bitrate_str=bitrate,
            filename=filename,
        )
    except httpx.HTTPStatusError as exc:
        raise HTTPException(status_code=exc.response.status_code, detail="Chunk not found on origin") from exc
    except httpx.RequestError as exc:
        raise HTTPException(status_code=502, detail="Origin unreachable") from exc

    latency_ms = round((time.perf_counter() - start) * 1000.0, 2)
    chunk_id = f"{video_id}/{bitrate}/{filename}"
    segment_num = parse_segment_num(filename) or 0
    bitrate_num = parse_bitrate(bitrate)

    db.log_delivery(
        client_id=resolved_client,
        chunk_id=chunk_id,
        video_id=video_id,
        segment_num=segment_num,
        bitrate=bitrate_num,
        is_cache_hit=1 if is_hit else 0,
        latency_ms=latency_ms,
        bytes_served=len(data),
        eviction_policy=settings.eviction_policy,
    )

    return Response(
        content=data,
        media_type="video/mp2t",
        headers={
            "X-Cache": "HIT" if is_hit else "MISS",
            "X-Eviction-Policy": settings.eviction_policy,
            "Cache-Control": "no-store",
        },
    )
