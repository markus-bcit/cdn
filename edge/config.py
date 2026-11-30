import os
from dataclasses import dataclass

VALID_POLICIES = {"lru", "video_aware"}


def validate_policy(policy: str) -> str:
    normalized = policy.strip().lower()
    if normalized not in VALID_POLICIES:
        raise ValueError(
            f"Unsupported eviction policy '{policy}'. Expected one of {sorted(VALID_POLICIES)}."
        )
    return normalized


@dataclass
class Settings:
    origin_url: str = os.getenv("ORIGIN_URL", "http://origin:80/media").rstrip("/")
    cache_dir: str = os.getenv("CACHE_DIR", "/app/cache")
    cache_max_bytes: int = int(os.getenv("CACHE_MAX_BYTES", str(200 * 1024 * 1024)))
    eviction_policy: str = validate_policy(os.getenv("EVICTION_POLICY", "lru"))
    sqlite_db_path: str = os.getenv("SQLITE_DB_PATH", "/app/data/edge.db")
    prefetch_enabled: bool = os.getenv("PREFETCH_ENABLED", "true").lower() == "true"


settings = Settings()
