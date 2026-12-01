-- Edge CDN Streaming Analytics Star Schema (DuckDB)

DROP TABLE IF EXISTS fact_origin_fetch;
DROP TABLE IF EXISTS fact_chunk_delivery;
DROP TABLE IF EXISTS dim_client;
DROP TABLE IF EXISTS dim_content;
DROP TABLE IF EXISTS dim_time;

CREATE TABLE dim_time (
    time_key   INTEGER PRIMARY KEY,
    timestamp  TIMESTAMP NOT NULL,
    hour       INTEGER NOT NULL,
    minute     INTEGER NOT NULL,
    is_peak    INTEGER NOT NULL -- 1 during morning (07-09) & evening (17-22) peaks
);

CREATE TABLE dim_content (
    content_key  INTEGER PRIMARY KEY,
    chunk_id     VARCHAR UNIQUE NOT NULL,
    video_id     VARCHAR NOT NULL,
    video_title  VARCHAR NOT NULL,
    genre        VARCHAR NOT NULL,
    duration_sec INTEGER NOT NULL,
    segment_num  INTEGER NOT NULL,
    bitrate      INTEGER NOT NULL,
    bitrate_tier VARCHAR NOT NULL -- 'low', 'mid', 'high'
);

CREATE TABLE dim_client (
    client_key INTEGER PRIMARY KEY,
    client_id  VARCHAR UNIQUE NOT NULL,
    session_id VARCHAR NOT NULL,
    sim_hour   INTEGER NOT NULL
);

CREATE TABLE fact_chunk_delivery (
    delivery_id     INTEGER PRIMARY KEY,
    time_key        INTEGER NOT NULL REFERENCES dim_time(time_key),
    content_key     INTEGER NOT NULL REFERENCES dim_content(content_key),
    client_key      INTEGER NOT NULL REFERENCES dim_client(client_key),
    eviction_policy VARCHAR NOT NULL, -- 'lru' or 'video_aware'
    is_cache_hit    INTEGER NOT NULL, -- 1 or 0
    latency_ms      DOUBLE NOT NULL,
    bytes_served    BIGINT NOT NULL,
    backhaul_bytes  BIGINT NOT NULL   -- 0 if HIT, bytes_served if MISS
);

CREATE TABLE fact_origin_fetch (
    fetch_id        INTEGER PRIMARY KEY,
    time_key        INTEGER NOT NULL REFERENCES dim_time(time_key),
    content_key     INTEGER NOT NULL REFERENCES dim_content(content_key),
    eviction_policy VARCHAR NOT NULL, -- 'lru' or 'video_aware'
    is_prefetch     INTEGER NOT NULL, -- 1 = speculative prefetch, 0 = client miss
    bytes_fetched   BIGINT NOT NULL,
    latency_ms      DOUBLE NOT NULL
);
