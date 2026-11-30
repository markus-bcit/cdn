"""Configure Toxiproxy backhaul latency between cdn-edge and cdn-origin."""

import httpx

DEFAULT_API_URL = "http://localhost:8474"
DEFAULT_PROXY_NAME = "origin_backhaul"


def configure_toxiproxy(
    api_url: str = DEFAULT_API_URL,
    proxy_name: str = DEFAULT_PROXY_NAME,
    listen: str = "0.0.0.0:8081",
    upstream: str = "origin:80",
    latency_ms: int = 120,
    jitter_ms: int = 30,
) -> dict:
    """Idempotently recreate the origin_backhaul proxy with downstream RTT latency."""
    base = api_url.rstrip("/")
    with httpx.Client(base_url=base, timeout=10.0) as client:
        client.delete(f"/proxies/{proxy_name}")
        resp = client.post(
            "/proxies",
            json={
                "name": proxy_name,
                "listen": listen,
                "upstream": upstream,
                "enabled": True,
            },
        )
        resp.raise_for_status()

        if latency_ms > 0 or jitter_ms > 0:
            toxic_resp = client.post(
                f"/proxies/{proxy_name}/toxics",
                json={
                    "name": "backhaul_latency",
                    "type": "latency",
                    "stream": "downstream",
                    "toxicity": 1.0,
                    "attributes": {
                        "latency": latency_ms,
                        "jitter": jitter_ms,
                    },
                },
            )
            toxic_resp.raise_for_status()

        verify_resp = client.get(f"/proxies/{proxy_name}")
        verify_resp.raise_for_status()
        return verify_resp.json()
