# Live Demo Walkthrough (10–12 Minutes)

This script walks through both **COMP 7171** (Edge CDN proxy, SQLite WAL cache, LRU vs. Video-Aware eviction) and **COMP 8071** (DuckDB Star Schema, OLAP analytics, and visualizations).

---

## Pre-Demo Checklist (2 Minutes Before Presenting)

1. Confirm Docker containers are running (`cdn-origin`, `cdn-edge`, `cdn-toxiproxy`):
   ```bash
   docker compose up -d
   curl -s http://localhost:8000/health
   ```
2. Start the COMP 8071 Warehouse Analytics server (if not already running):
   ```bash
   uv run python -m warehouse.app --port 8050
   ```
3. Open **3 browser tabs**:
   - **Tab 1:** `http://localhost:8000/dashboard` (Edge Admin Monitor) — click **`Reset → LRU`** so the cache starts clean (`0 / 200 MB`, `0` requests).
   - **Tab 2:** `http://localhost:8000/dashboard` (a second viewer tab—note it gets its own unique `tab-xxxx` `client_id`).
   - **Tab 3:** `http://localhost:8050` (COMP 8071 DuckDB Warehouse Analytics UI).

*(Offline backup note: if presentation room Wi-Fi blocks `hls.js` from jsDelivr, the **`Fetch seg 0–4`** button on `/dashboard` runs 100% locally against `cdn-edge`.)*

---

## Part 1: Problem & System Architecture (~1.5 min)

- **Motivation (Netskrt-inspired transit CDN):** Trains, buses, and aircraft carry storage-constrained edge cache nodes (`200 MiB` cap here) behind slow, expensive cellular/satellite backhaul links (`limit_rate 2m` on Nginx Origin + `120ms ± 30ms` Toxiproxy RTT in benchmarks).
- **Two-tier database architecture:**
  - **Edge OLTP (COMP 7171):** FastAPI caching proxy + SQLite in WAL mode (`chunks`, `delivery_log`, `origin_fetches`) serving `1.68 GiB` of `ffmpeg`-chunked HLS video (`Big Buck Bunny`, `Tears of Steel`, `Sintel` at `480p`, `720p`, `1080p`).
  - **Warehouse OLAP (COMP 8071):** Batch Python ETL (`warehouse/etl.py`) loading edge telemetry into a DuckDB Star Schema (`fact_chunk_delivery`, `fact_origin_fetch`, `dim_time`, `dim_content`, `dim_client`).

---

## Part 2: Live Multi-Tab Edge Cache Walkthrough (~3.5 min)

Switch to **Tab 1** (`http://localhost:8000/dashboard`):

1. **Cold Cache under `LRU` (Viewer 1):**
   - Point out the `LRU` policy badge, `0 / 200 MB` quota bar, and Tab 1's unique `client_id=tab-...` shown under the player.
   - Keep `bunny` · `720p` selected and click **`Load Stream`** (or **`Fetch seg 0–4`**).
   - Watch the **Recent Delivery Log** update live (250ms polling):
     - Initial segments arrive with amber **`MISS`** badges (~`700–900ms` latency pulled from Origin over the `2 MB/s` throttled link).
     - **Cache Disk Quota** rises and **Cached on Disk** lists `bunny/720p/seg_000.ts..` with `hit_count = 1`.
2. **Second Viewer Hitting Cache (Tab 2):**
   - Switch to **Tab 2** (`http://localhost:8000/dashboard`, pointing out its *different* `tab-xxxx` `client_id`).
   - Load the same `bunny` · `720p` stream (**`Load Stream`** or **`Fetch seg 0–4`**).
   - Point out that Tab 2's requests return green **`HIT`** badges in low milliseconds (`Cache-Control: no-store` guarantees these are genuine Edge CDN hits, not browser cache).
   - Switch back to **Tab 1** (or watch right in Tab 2): **Cache Hit Rate** climbs, **Client Backhaul Saved** grows, **Content Hit vs. Miss Breakdown** turns green for `bunny · 720p`, and `hit_count` increments to `2+`.
3. **Switch to `Video-Aware`:**
   - Click **`Reset → Video-Aware`** (wipes disk cache + SQLite and activates `video_aware`).
   - Click **`Fetch seg 0–4`** once.
   - Point out two things right away:
     1. In **KPI cards**, `origin_fetches` and `prefetches` show `seg_005.ts` was proactively fetched in the background (landing in **Cached on Disk** with `hit_count = 0` so prefetch doesn't inflate viewer demand).
     2. Briefly explain the three `video_aware` mechanisms: sequential `N+1` prefetch (`Semaphore(6)`), early-segment pinning (`seg 0..3` + capped video/chunk popularity + `8s` prefetch grace), and abandoned-tail pruning (`seg >= 20` with `hit_count <= 1`).

---

## Part 3: 24-Hour Diurnal Warehouse & OLAP Analytics (~4.5 min)

Switch to **Tab 3** (`http://localhost:8050`):

- **Transition:** *"A few browser tabs show the mechanism clearly, so to stress-test the `200 MiB` quota under real eviction pressure, we replayed a seeded 24-hour diurnal workload (`446` viewer sessions, `17,854` segment requests per policy, `120ms ± 30ms` Toxiproxy RTT) and loaded all `35,708` delivery rows into DuckDB."*

1. **Executive Overview tab:**
   - Walk through the **4 KPI Delta Cards**:
     - **Hit Rate:** `31.7%` (`LRU`) → **`93.2%` (`Video-Aware`)** (`+61.5` percentage points)
     - **Avg Latency:** `278.4 ms` → **`53.6 ms`** (**`5.2×` faster**; P95 drops from `1,164.9 ms` → `295.9 ms`)
     - **Client Backhaul Saved:** **`22.82 GB`** vs. `7.80 GB`
     - **Total Origin Transfer (The Trade-Off):** **`17.52 GB`** (`Video-Aware`, including `16.11 GB` speculative prefetches) vs. `16.43 GB` (`LRU`) — **`+6.6%` total origin traffic** in exchange for `5.2×` lower client latency and fewer evictions (`867` vs. `940`).
   - Hover over the **24-Hour Diurnal Traffic & Hit Rate Timeline**: point out Morning Commute (`07–09h`) and Evening Prime (`17–22h`) peaks where `LRU` sinks to `21–26%` while `Video-Aware` stays at `84–94%`.
   - Toggle an interactive slicer (e.g., set **Video = Sintel** and **Traffic Window = Peak**) to demonstrate live DuckDB filtering (`LRU` drops to `11.4%` vs. `83.4%` for `Video-Aware`).
   - Point out **Content Hit vs. Miss Comparison** (`Big Buck Bunny 720p` drives the highest hit count; `Sintel 720p` and `Tears of Steel 1080p` suffer the most misses under `LRU`).
2. **Drop-Off & Content Deep-Dive tab:**
   - Show the per-video retention curves (`seg 0..147`) and the dashed **`seg 20`** threshold, explaining why protecting `seg 0..3` and pruning single-hit tails matches real viewer drop-off (`1080p` drops steeper than `480p`).
3. **OLAP SQL Workbench & Schema tab:**
   - Show the **Star Schema** (`fact_chunk_delivery`: 35,708 rows; `fact_origin_fetch`: 25,032 rows; `dim_time`: 1,443; `dim_content`: 1,063; `dim_client`: 446).
   - Click **`Q1: Rollup by Policy, Video & Hour`** (highlighting `GROUP BY ROLLUP`) and **`Q3: LRU vs. Video-Aware Experiment`** and press **`Run OLAP Query in DuckDB`** to show sub-50ms analytical execution live.
4. **Exported Report Charts tab:**
   - Briefly show the 5 publication-ready PNG figures generated by `warehouse/plots.py`.

---

## Part 4: Likely Q&A Talking Points

- **"Isn't `N+1` prefetching unfair vs. `LRU`?"**
  - Yes if you only report hit rate—which is why `fact_origin_fetch` separates speculative prefetches (`16.11 GB`) from client miss backhaul (`1.40 GB`). At full diurnal scale, `video_aware` costs only `+6.6%` extra origin transfer while slashing client latency by `5.2×` and lowering evictions (`867` vs. `940`).
- **"Why SQLite at the Edge and DuckDB in the Warehouse?"**
  - Textbook OLTP vs. OLAP separation: SQLite WAL gives embedded row-level concurrency at the edge without a DB daemon; DuckDB gives embedded columnar vectorized OLAP (`ROLLUP`, `PERCENTILE_CONT`, 35k-row joins in ~20–40ms) which SQLite lacks (`ROLLUP` isn't supported in SQLite).
- **"Why Python instead of Rust + PySpark from the initial proposal?"**
  - FastAPI async I/O + DuckDB's C++ vectorized engine handled the workload cleanly without JVM/Spark cluster overhead, letting us focus on realistic HLS streaming, Toxiproxy RTT simulation, and Star Schema analytics within the 5-week schedule.
