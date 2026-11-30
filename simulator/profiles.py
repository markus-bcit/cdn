"""Workload profiles, video catalog metadata, and 24-hour diurnal session scheduling."""

from dataclasses import asdict, dataclass
import random
from typing import TypedDict


class VideoInfo(TypedDict):
    title: str
    genre: str
    duration_sec: int
    segments: int


class HourProfile(TypedDict):
    is_peak: int
    sessions: int
    bitrate_weights: tuple[float, float, float]  # (480p, 720p, 1080p)
    depth_scale: float


VIDEO_CATALOG: dict[str, VideoInfo] = {
    "bunny": {
        "title": "Big Buck Bunny",
        "genre": "animation",
        "duration_sec": 600,
        "segments": 100,
    },
    "tears": {
        "title": "Tears of Steel",
        "genre": "sci-fi",
        "duration_sec": 738,
        "segments": 123,
    },
    "sintel": {
        "title": "Sintel",
        "genre": "fantasy",
        "duration_sec": 888,
        "segments": 148,
    },
}

# Zipf-like popularity weights (~55% / 30% / 15%)
VIDEO_IDS = ("bunny", "tears", "sintel")
VIDEO_WEIGHTS = (0.55, 0.30, 0.15)
BITRATE_TIERS = ("480p", "720p", "1080p")

# Engagement tier drop-off modifier by bitrate: 1080p drops slightly earlier than 480p.
BITRATE_DEPTH_FACTOR = {
    "480p": 1.12,
    "720p": 1.00,
    "1080p": 0.82,
}

# 24-hour diurnal arrival schedule (~438 sessions total at session_scale=1.0).
HOURLY_PROFILES: dict[int, HourProfile] = {
    0: {"is_peak": 0, "sessions": 3, "bitrate_weights": (0.50, 0.35, 0.15), "depth_scale": 0.70},
    1: {"is_peak": 0, "sessions": 2, "bitrate_weights": (0.50, 0.35, 0.15), "depth_scale": 0.65},
    2: {"is_peak": 0, "sessions": 2, "bitrate_weights": (0.50, 0.35, 0.15), "depth_scale": 0.65},
    3: {"is_peak": 0, "sessions": 2, "bitrate_weights": (0.50, 0.35, 0.15), "depth_scale": 0.65},
    4: {"is_peak": 0, "sessions": 2, "bitrate_weights": (0.50, 0.35, 0.15), "depth_scale": 0.70},
    5: {"is_peak": 0, "sessions": 4, "bitrate_weights": (0.50, 0.35, 0.15), "depth_scale": 0.75},
    6: {"is_peak": 0, "sessions": 10, "bitrate_weights": (0.45, 0.40, 0.15), "depth_scale": 0.85},
    7: {"is_peak": 1, "sessions": 28, "bitrate_weights": (0.45, 0.45, 0.10), "depth_scale": 0.90},
    8: {"is_peak": 1, "sessions": 32, "bitrate_weights": (0.45, 0.45, 0.10), "depth_scale": 0.90},
    9: {"is_peak": 1, "sessions": 30, "bitrate_weights": (0.45, 0.45, 0.10), "depth_scale": 0.92},
    10: {"is_peak": 0, "sessions": 14, "bitrate_weights": (0.35, 0.45, 0.20), "depth_scale": 0.95},
    11: {"is_peak": 0, "sessions": 12, "bitrate_weights": (0.35, 0.45, 0.20), "depth_scale": 0.95},
    12: {"is_peak": 0, "sessions": 14, "bitrate_weights": (0.35, 0.45, 0.20), "depth_scale": 0.95},
    13: {"is_peak": 0, "sessions": 11, "bitrate_weights": (0.35, 0.45, 0.20), "depth_scale": 0.95},
    14: {"is_peak": 0, "sessions": 10, "bitrate_weights": (0.35, 0.45, 0.20), "depth_scale": 0.95},
    15: {"is_peak": 0, "sessions": 12, "bitrate_weights": (0.35, 0.45, 0.20), "depth_scale": 1.00},
    16: {"is_peak": 0, "sessions": 20, "bitrate_weights": (0.30, 0.45, 0.25), "depth_scale": 1.05},
    17: {"is_peak": 1, "sessions": 35, "bitrate_weights": (0.25, 0.45, 0.30), "depth_scale": 1.10},
    18: {"is_peak": 1, "sessions": 40, "bitrate_weights": (0.25, 0.45, 0.30), "depth_scale": 1.15},
    19: {"is_peak": 1, "sessions": 42, "bitrate_weights": (0.25, 0.45, 0.30), "depth_scale": 1.20},
    20: {"is_peak": 1, "sessions": 42, "bitrate_weights": (0.25, 0.45, 0.30), "depth_scale": 1.20},
    21: {"is_peak": 1, "sessions": 38, "bitrate_weights": (0.25, 0.45, 0.30), "depth_scale": 1.15},
    22: {"is_peak": 1, "sessions": 33, "bitrate_weights": (0.25, 0.45, 0.30), "depth_scale": 1.05},
    23: {"is_peak": 0, "sessions": 8, "bitrate_weights": (0.40, 0.40, 0.20), "depth_scale": 0.80},
}


@dataclass(frozen=True)
class SessionSpec:
    client_id: str
    sim_hour: int
    is_peak: int
    offset_seconds: float
    video_id: str
    genre: str
    bitrate: str
    target_segments: int
    max_segments: int

    def to_dict(self) -> dict:
        return asdict(self)


def _sample_target_segments(
    max_segs: int,
    bitrate: str,
    depth_scale: float,
    rng: random.Random,
) -> int:
    """Sample realistic viewer drop-off depth using tiered engagement + bitrate modifier."""
    bucket = rng.random()
    if bucket < 0.25:
        base = rng.randint(3, 10)
    elif bucket < 0.70:
        base = rng.randint(15, 45)
    elif bucket < 0.90:
        base = rng.randint(50, min(90, max_segs))
    else:
        base = rng.randint(int(0.88 * max_segs), max_segs)

    adjusted = round(base * depth_scale * BITRATE_DEPTH_FACTOR[bitrate])
    return max(2, min(max_segs, adjusted))


def generate_diurnal_schedule(
    duration_minutes: float = 30.0,
    seed: int = 42,
    session_scale: float = 1.0,
) -> list[SessionSpec]:
    """Generate deterministic 24-hour viewer sessions compressed into `duration_minutes`."""
    rng = random.Random(seed)
    total_seconds = duration_minutes * 60.0
    hour_span = total_seconds / 24.0
    sessions: list[SessionSpec] = []

    for hour in range(24):
        profile = HOURLY_PROFILES[hour]
        count = max(1, round(profile["sessions"] * session_scale))
        h_start = hour * hour_span
        h_end = (hour + 1) * hour_span

        # Leave small margin inside the hour for smoother transitions
        offsets = sorted(rng.uniform(h_start, h_end) for _ in range(count))
        for idx, offset in enumerate(offsets):
            video_id = rng.choices(VIDEO_IDS, weights=VIDEO_WEIGHTS, k=1)[0]
            bitrate = rng.choices(BITRATE_TIERS, weights=profile["bitrate_weights"], k=1)[0]
            info = VIDEO_CATALOG[video_id]
            target_segs = _sample_target_segments(
                info["segments"], bitrate, profile["depth_scale"], rng
            )
            sessions.append(
                SessionSpec(
                    client_id=f"sim_h{hour:02d}_{idx:03d}",
                    sim_hour=hour,
                    is_peak=profile["is_peak"],
                    offset_seconds=round(offset, 3),
                    video_id=video_id,
                    genre=info["genre"],
                    bitrate=bitrate,
                    target_segments=target_segs,
                    max_segments=info["segments"],
                )
            )

    sessions.sort(key=lambda s: s.offset_seconds)
    return sessions
