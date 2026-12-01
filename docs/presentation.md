# Edge Video CDN & Streaming Analytics Warehouse

> **Real-world inspiration:** How transit streaming providers (like NetSkrt) deliver smooth video on trains, buses, and flights using a small local edge server and a data warehouse that turns playback logs into capacity insights.

---

## 1. The Problem & Goal

On transit vehicles, two constraints collide:
- **Slow, costly backhaul:** The cellular or satellite link back to the main content servers is bandwidth-limited and high-latency.
- **Limited onboard storage:** A local cache box on the vehicle can only hold a fraction of the full video library (`200 MB` in our model vs. `1.68 GB` catalog).

**What this project builds:**
1. **An Edge Video Cache (COMP 7171):** A local caching node that stores video chunks close to viewers so repeat requests never cross the backhaul link.
2. **A Streaming Data Warehouse (COMP 8071):** A structured analytical database built over a simulated 24-hour day of viewing (`35,700+` chunk deliveries) to uncover viewer habits, peak traffic patterns, and bandwidth savings.

---

## 2. How the System Fits Together

```mermaid
flowchart TB
    subgraph EdgeTier["Live Edge Streaming (COMP 7171)"]
        direction LR
        Viewers["Viewers & 24h Traffic"] -->|"Request video chunks"| Edge["Edge Cache Node (200 MB Cap)"]
        Edge -->|"Cache MISS only"| Backhaul["Slow Wireless Link (120ms)"]
        Backhaul -->|"Fetch missing chunk"| Origin["Origin Video Library (1.68 GB)"]
    end

    subgraph WarehouseTier["Analytics Data Warehouse (COMP 8071)"]
        direction LR
        Logs["Edge Delivery Logs"] -->|"Clean & map 24h clock"| ETL["Python ETL Pipeline"]
        ETL -->|"Load Star Schema"| DW["DuckDB Data Warehouse"]
        DW -->|"OLAP queries"| UI["Interactive BI & Charts"]
    end

    Edge -->|"Log hits, misses & wait time"| Logs
```

| Component | Purpose |
|---|---|
| **Origin Video Server** | Holds 3 full movies (*Big Buck Bunny*, *Tears of Steel*, *Sintel*) split into 6-second chunks across `480p`, `720p`, and `1080p` |
| **Edge Cache Node** | Serves viewers locally whenever possible, tracks what is cached, and logs every chunk delivery |
| **24-Hour Traffic Simulator** | Replays 446 viewer sessions across morning commutes, midday lulls, and evening prime time |
| **Analytics Data Warehouse** | Organizes logs by **Time**, **Content**, and **Viewer Session** to answer streaming and caching questions |

---

## 3. Tech Stack & Code Glimpse

| Layer | Language / Tool | What It Runs |
|---|---|---|
| **Edge Proxy & Simulator** | **Python** (`FastAPI`, `asyncio`, `httpx`) | Async HLS segment proxy, concurrent viewer simulator, ETL pipeline |
| **Edge Metadata & Warehouse** | **SQL** (`SQLite` WAL + `DuckDB`) | Edge chunk tracking, Star Schema tables, analytical `ROLLUP` queries |
| **Media, Backhaul & Infra** | **Docker Compose**, **Nginx**, **`ffmpeg`**, **Toxiproxy** | HLS video chunking, `2 MB/s` bandwidth cap, `120ms` link delay, single-command stack |
| **Dashboards & Charts** | **HTML / JS** (`hls.js`) + **Matplotlib / Seaborn** | Live browser video monitor (`:8000`) & interactive DuckDB analytics UI (`:8050`) |

**Python — Edge Cache Lookup & Request Coalescing (`edge/cache_manager.py`):**

```python
async with self._get_lock(chunk_id):
    cached = db.get_cached_chunk(chunk_id)
    if cached is not None and local_path.exists():
        async with aiofiles.open(local_path, "rb") as f:
            data = await f.read()
        db.record_cache_hit(chunk_id)
        return data, True  # Cache HIT

    resp = await http_client.get(f"{settings.origin_url}/{chunk_id}")
    await self._store_segment(chunk_id, video_id, segment_num, bitrate, resp.content, is_prefetch=False)
    return resp.content, False  # Cache MISS (fetched from Origin)
```

**SQL — Hourly Bandwidth Savings Rollup (`warehouse/queries.sql`):**

```sql
SELECT
    f.eviction_policy,
    dc.video_title,
    dt.hour,
    ROUND(100.0 * SUM(f.is_cache_hit) / COUNT(*), 1) AS hit_rate_pct,
    ROUND((SUM(f.bytes_served) - SUM(f.backhaul_bytes)) / 1048576.0, 2) AS backhaul_mb_saved
FROM fact_chunk_delivery f
JOIN dim_content dc ON f.content_key = dc.content_key
JOIN dim_time dt    ON f.time_key = dt.time_key
GROUP BY ROLLUP (f.eviction_policy, dc.video_title, dt.hour);
```

---

## 4. Daily Traffic Patterns & Peak Hours

To study a realistic transit day without waiting 24 hours, we compressed a full day's viewing cycle—quiet overnight hours, a morning commute bump (`7–9 AM`), a calm afternoon, and a heavy evening surge (`5–10 PM`).

![24-Hour Diurnal Traffic Demand](../warehouse/charts/02_hourly_diurnal_traffic.png)

- **Evening prime time drives the crunch:** When concurrent viewers spike and more people stream `720p`/`1080p`, simple caching fills up and churns rapidly (`21–26%` hit rate).
- **Consistent local delivery:** With video-aware caching enabled, local hit rates hold steady at **`84–94%`** even through peak hours.

---

## 5. What Content Drives Traffic & Bandwidth?

Understanding *what* people watch—and *how long* they stay—is the core job of the data warehouse:

![Content Hits vs Misses](../warehouse/charts/03_content_hits_misses.png)

- **Popularity is heavily skewed:** *Big Buck Bunny* accounts for just over half of all requests, making it the single biggest source of bandwidth savings when kept in cache.
- **Quality tier matters:** `1080p` files are over **4× larger** per chunk than `480p`, so a handful of `1080p` viewers consume disproportionate cache space and backhaul bandwidth.

---

## 6. How Viewers Actually Watch (Drop-Off & Genre Trends)

![Viewer Drop-Off Curves](../warehouse/charts/04_viewer_dropoff_curve.png)

- **Most viewers drop off early:** Retention falls steadily across the first 20–40 segments (~2–4 minutes), meaning opening segments are watched far more often than video endings.
- **Higher quality drops faster:** `1080p` streams taper off earlier than `480p`, making deep `1080p` chunks poor candidates to keep in limited storage.

![Genre and Peak Performance](../warehouse/charts/05_genre_peak_performance.png)

- **Peak vs. Off-Peak by Genre:** Animation (*Big Buck Bunny*) delivers the largest bandwidth savings during peak travel hours (`10.2 GB` saved), while longer long-tail titles like Fantasy (*Sintel*) drop sharply under basic caching (`11.4%` hit rate during peak hours).

---

## 7. Turning Insights Into Smarter Caching

Using those drop-off and popularity patterns from the warehouse, we tested upgrading the edge node from **standard recency caching (LRU)** to a **video-aware strategy** (protecting opening segments, pruning abandoned endings, and preloading the next 6-second chunk):

| Outcome Over a Simulated Day | Standard Cache (LRU) | Video-Aware Cache | Impact |
|---|---:|---:|---|
| **Served Locally (Cache Hit Rate)** | `31.7%` | **`93.2%`** | **3× more local hits** |
| **Average Viewer Wait Time** | `278 ms` | **`54 ms`** | **5.2× faster delivery** |
| **Bandwidth Kept Off Backhaul** | `7.8 GB` | **`22.8 GB`** | **`+15.0 GB` saved for viewers** |
| **Total Origin Traffic (incl. Preload)** | `16.4 GB` | `17.5 GB` | **`+6.6%` background preload cost** |

![Policy Comparison](../warehouse/charts/01_policy_comparison.png)

> **Key engineering takeaway:** Preloading the next video chunk makes playback dramatically smoother (`5.2×` faster), but if a viewer exits right after, that preloaded chunk goes unused—costing ~`6.6%` extra backhaul traffic.

---

## 8. How the Data Warehouse Organizes Everything

To make slicing by video, quality, hour, and viewer effortless, the warehouse follows a classic **Star Schema** centered on chunk delivery events:

```mermaid
erDiagram
    DELIVERY_EVENTS }o--|| TIME_OF_DAY : "when"
    DELIVERY_EVENTS }o--|| VIDEO_CONTENT : "what video & tier"
    DELIVERY_EVENTS }o--|| VIEWER_SESSIONS : "who watched"
    ORIGIN_TRANSFERS }o--|| TIME_OF_DAY : "when fetched"
    ORIGIN_TRANSFERS }o--|| VIDEO_CONTENT : "what chunk"

    DELIVERY_EVENTS {
        string policy "lru or video_aware"
        int cache_hit "1=local hit, 0=miss"
        float wait_time_ms "viewer latency"
        bigint bytes_saved "backhaul avoided"
    }
    ORIGIN_TRANSFERS {
        string policy "lru or video_aware"
        int is_preload "1=prefetch, 0=miss"
        bigint bytes_fetched "origin traffic"
    }
    TIME_OF_DAY {
        int hour "0..23"
        int is_peak "commute & evening peak"
    }
    VIDEO_CONTENT {
        string title "Bunny, Tears, Sintel"
        string genre "animation, sci-fi, fantasy"
        string quality "480p, 720p, 1080p"
        int segment_num "chunk index"
    }
    VIEWER_SESSIONS {
        string viewer_id "unique viewer session"
        int start_hour "arrival hour"
    }
```

**Questions the warehouse answers in milliseconds:**
1. **Hourly Bandwidth Rollup:** How much backhaul data was saved per movie and per hour of the day?
2. **Viewer Engagement Funnel:** At what point in each video do viewers stop watching across `480p`, `720p`, and `1080p`?
3. **Peak-Hour Capacity Planning:** How do hit rates and traffic volume shift by genre between commute/evening peaks and quiet hours?
4. **Strategy Trade-Offs:** How much faster is video-aware caching, and how much extra origin traffic does preloading consume?
