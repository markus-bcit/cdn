import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    origin_url: str = os.getenv("ORIGIN_URL", "http://origin:80/media").rstrip("/")
    cache_dir: str = os.getenv("CACHE_DIR", "/app/cache")
    cache_max_bytes: int = int(os.getenv("CACHE_MAX_BYTES", str(200 * 1024 * 1024)))
    eviction_policy: str = os.getenv("EVICTION_POLICY", "lru").lower()
    sqlite_db_path: str = os.getenv("SQLITE_DB_PATH", "/app/data/edge.db")
    prefetch_enabled: bool = os.getenv("PREFETCH_ENABLED", "true").lower() == "true"


settings = Settings()
