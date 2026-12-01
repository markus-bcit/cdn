-- OLAP Analytical Queries for Edge CDN Data Warehouse (COMP 8071)

-- Query 1 (ROLLUP): Cache Hit Rate & Backhaul Bandwidth Saved by
-- Policy, Video Title, and Hour of Day
SELECT
    f.eviction_policy,
    dc.video_title,
    dt.hour,
    COUNT(*)                                                          AS total_requests,
    SUM(f.is_cache_hit)                                               AS cache_hits,
    ROUND(100.0 * SUM(f.is_cache_hit) / COUNT(*), 1)                  AS hit_rate_pct,
    ROUND((SUM(f.bytes_served) - SUM(f.backhaul_bytes)) / 1048576.0, 2) AS backhaul_mb_saved
FROM fact_chunk_delivery f
JOIN dim_content dc ON f.content_key = dc.content_key
JOIN dim_time dt    ON f.time_key = dt.time_key
GROUP BY ROLLUP (f.eviction_policy, dc.video_title, dt.hour)
ORDER BY f.eviction_policy NULLS LAST, dc.video_title NULLS LAST, dt.hour NULLS LAST;



-- Query 2 (DRILLDOWN): Viewer Drop-Off Depth by Video & Bitrate Tier

WITH seg_viewers AS (
    SELECT
        dc.video_id,
        dc.video_title,
        dc.bitrate_tier,
        dc.segment_num,
        COUNT(DISTINCT f.client_key) AS unique_viewers
    FROM fact_chunk_delivery f
    JOIN dim_content dc ON f.content_key = dc.content_key
    WHERE f.eviction_policy = 'lru'
    GROUP BY dc.video_id, dc.video_title, dc.bitrate_tier, dc.segment_num
),
initial_viewers AS (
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
    ROUND(100.0 * s.unique_viewers / i.start_viewers, 1) AS retention_pct
FROM seg_viewers s
JOIN initial_viewers i
  ON s.video_id = i.video_id AND s.bitrate_tier = i.bitrate_tier
ORDER BY s.video_id, s.bitrate_tier, s.segment_num;



-- Query 3 (EXPERIMENT): LRU vs. Video-Aware Policy Comparison
-- (Client Hit Rate, Latency, Client Backhaul, and Prefetch Overhead)

WITH origin_agg AS (
    SELECT
        eviction_policy,
        SUM(CASE WHEN is_prefetch = 1 THEN 1 ELSE 0 END) AS prefetch_fetches,
        ROUND(SUM(CASE WHEN is_prefetch = 1 THEN bytes_fetched ELSE 0 END) / 1048576.0, 2) AS prefetch_mb,
        ROUND(SUM(bytes_fetched) / 1048576.0, 2) AS total_origin_mb
    FROM fact_origin_fetch
    GROUP BY eviction_policy
)
SELECT
    f.eviction_policy,
    COUNT(*)                                           AS total_requests,
    SUM(f.is_cache_hit)                                AS cache_hits,
    ROUND(100.0 * SUM(f.is_cache_hit) / COUNT(*), 2)   AS hit_rate_pct,
    ROUND(AVG(f.latency_ms), 2)                        AS avg_latency_ms,
    ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY f.latency_ms), 2) AS p95_latency_ms,
    ROUND(SUM(f.bytes_served) / 1048576.0, 2)          AS total_served_mb,
    ROUND(SUM(f.backhaul_bytes) / 1048576.0, 2)        AS client_backhaul_mb,
    ROUND((SUM(f.bytes_served) - SUM(f.backhaul_bytes)) / 1048576.0, 2) AS client_saved_mb,
    o.prefetch_fetches,
    o.prefetch_mb,
    o.total_origin_mb
FROM fact_chunk_delivery f
JOIN origin_agg o ON f.eviction_policy = o.eviction_policy
GROUP BY f.eviction_policy, o.prefetch_fetches, o.prefetch_mb, o.total_origin_mb
ORDER BY f.eviction_policy;



-- Query 4 (CUBE / PROPOSAL): Demand, Hit Rate & Savings by Genre and
-- Peak vs. Off-Peak Window

SELECT
    f.eviction_policy,
    dc.genre,
    CASE WHEN dt.is_peak = 1 THEN 'Peak (07-09, 17-22)' ELSE 'Off-Peak' END AS traffic_window,
    COUNT(*)                                           AS requests,
    ROUND(100.0 * SUM(f.is_cache_hit) / COUNT(*), 1)   AS hit_rate_pct,
    ROUND(AVG(f.latency_ms), 2)                        AS avg_latency_ms,
    ROUND((SUM(f.bytes_served) - SUM(f.backhaul_bytes)) / 1048576.0, 2) AS backhaul_mb_saved
FROM fact_chunk_delivery f
JOIN dim_content dc ON f.content_key = dc.content_key
JOIN dim_time dt    ON f.time_key = dt.time_key
GROUP BY f.eviction_policy, dc.genre, dt.is_peak
ORDER BY f.eviction_policy, dt.is_peak DESC, requests DESC;



-- Query 5 (CONTENT HOTSPOTS): Most Cache-Hit & Most Cache-Missed
-- Content by Video Title & Bitrate Tier

SELECT
    f.eviction_policy,
    dc.video_title,
    dc.bitrate_tier,
    COUNT(*)                                           AS total_requests,
    SUM(f.is_cache_hit)                                AS cache_hits,
    COUNT(*) - SUM(f.is_cache_hit)                     AS cache_misses,
    ROUND(100.0 * SUM(f.is_cache_hit) / COUNT(*), 1)   AS hit_rate_pct,
    ROUND(SUM(f.backhaul_bytes) / 1048576.0, 2)        AS backhaul_mb
FROM fact_chunk_delivery f
JOIN dim_content dc ON f.content_key = dc.content_key
GROUP BY f.eviction_policy, dc.video_title, dc.bitrate_tier
ORDER BY f.eviction_policy, total_requests DESC;
