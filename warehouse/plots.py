"""Generate publication-quality Matplotlib/Seaborn charts from DuckDB warehouse."""

import argparse
from pathlib import Path

import duckdb
import matplotlib
import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns

matplotlib.use("Agg")

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DB = REPO_ROOT / "warehouse" / "cdn_warehouse.duckdb"
DEFAULT_OUT = REPO_ROOT / "warehouse" / "charts"

POLICY_COLORS = {"lru": "#3b82f6", "video_aware": "#10b981"}
TIER_COLORS = {"low": "#38bdf8", "mid": "#6366f1", "high": "#f59e0b"}
TIER_LABELS = {"low": "480p (low)", "mid": "720p (mid)", "high": "1080p (high)"}


def _configure_style() -> None:
    sns.set_theme(style="whitegrid", context="notebook")
    plt.rcParams.update(
        {
            "figure.dpi": 160,
            "savefig.dpi": 200,
            "axes.titleweight": "bold",
            "axes.titlesize": 12,
            "axes.labelsize": 10,
            "axes.spines.top": False,
            "axes.spines.right": False,
        }
    )


def plot_policy_comparison(con: duckdb.DuckDBPyConnection, out_dir: Path) -> Path:
    df = con.execute(
        """
        WITH origin_agg AS (
            SELECT
                eviction_policy,
                ROUND(SUM(CASE WHEN is_prefetch = 1 THEN bytes_fetched ELSE 0 END) / 1073741824.0, 2) AS prefetch_gb,
                ROUND(SUM(bytes_fetched) / 1073741824.0, 2) AS total_origin_gb
            FROM fact_origin_fetch
            GROUP BY eviction_policy
        )
        SELECT
            f.eviction_policy,
            ROUND(100.0 * SUM(f.is_cache_hit) / COUNT(*), 2) AS hit_rate_pct,
            ROUND(AVG(f.latency_ms), 2) AS avg_latency_ms,
            ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY f.latency_ms), 2) AS p95_latency_ms,
            ROUND(SUM(f.backhaul_bytes) / 1073741824.0, 2) AS client_backhaul_gb,
            ROUND((SUM(f.bytes_served) - SUM(f.backhaul_bytes)) / 1073741824.0, 2) AS client_saved_gb,
            o.prefetch_gb,
            o.total_origin_gb
        FROM fact_chunk_delivery f
        JOIN origin_agg o ON f.eviction_policy = o.eviction_policy
        GROUP BY f.eviction_policy, o.prefetch_gb, o.total_origin_gb
        ORDER BY f.eviction_policy;
        """
    ).df()

    fig, axes = plt.subplots(1, 3, figsize=(15, 4.8))
    labels = ["LRU", "Video-Aware"]
    colors = [POLICY_COLORS[p] for p in df["eviction_policy"]]

    # Panel 1: Cache Hit Rate
    bars1 = axes[0].bar(labels, df["hit_rate_pct"], color=colors, width=0.52)
    axes[0].set_ylim(0, 108)
    axes[0].set_ylabel("Client Cache Hit Rate (%)")
    axes[0].set_title("Cache Hit Rate Comparison")
    for bar, val in zip(bars1, df["hit_rate_pct"]):
        axes[0].text(bar.get_x() + bar.get_width() / 2, val + 2.2, f"{val:.1f}%", ha="center", fontweight="bold")

    # Panel 2: Avg & P95 Latency
    x = range(len(labels))
    w = 0.34
    b_avg = axes[1].bar([i - w / 2 for i in x], df["avg_latency_ms"], width=w, label="Avg Latency", color="#0ea5e9")
    b_p95 = axes[1].bar([i + w / 2 for i in x], df["p95_latency_ms"], width=w, label="P95 Latency", color="#f97316")
    axes[1].set_xticks(list(x), labels)
    axes[1].set_ylim(0, max(df["p95_latency_ms"]) * 1.18)
    axes[1].set_ylabel("Latency (ms)")
    axes[1].set_title("Client Delivery Latency")
    axes[1].legend(frameon=False)
    for bar in list(b_avg) + list(b_p95):
        h = bar.get_height()
        axes[1].text(bar.get_x() + bar.get_width() / 2, h + 20, f"{h:.0f}ms", ha="center", fontsize=8.5, fontweight="bold")

    # Panel 3: Bandwidth Profile (GB)
    b_saved = axes[2].bar([i - w / 2 for i in x], df["client_saved_gb"], width=w, label="Served from Edge (Saved)", color="#10b981")
    b_miss = axes[2].bar([i + w / 2 for i in x], df["client_backhaul_gb"], width=w, label="Client Miss Backhaul", color="#f59e0b")
    b_pf = axes[2].bar(
        [i + w / 2 for i in x],
        df["prefetch_gb"],
        bottom=df["client_backhaul_gb"],
        width=w,
        label="Speculative Prefetch",
        color="#8b5cf6",
    )
    axes[2].set_xticks(list(x), labels)
    axes[2].set_ylim(0, max(df["client_saved_gb"].max(), df["total_origin_gb"].max()) * 1.2)
    axes[2].set_ylabel("Data Volume (GB)")
    axes[2].set_title("Edge Savings vs. Total Origin Traffic")
    axes[2].legend(frameon=False, fontsize=8.5, loc="upper left")
    for idx, row in df.iterrows():
        axes[2].text(idx - w / 2, row["client_saved_gb"] + 0.4, f"{row['client_saved_gb']:.1f}G", ha="center", fontsize=8.5, fontweight="bold")
        axes[2].text(idx + w / 2, row["total_origin_gb"] + 0.4, f"{row['total_origin_gb']:.1f}G", ha="center", fontsize=8.5, fontweight="bold")

    fig.suptitle("Edge CDN Experiment: LRU vs. Video-Aware (17,854 Matched Requests / Policy, 200 MiB Cap)", fontsize=13, fontweight="bold", y=1.02)
    fig.tight_layout()
    out_path = out_dir / "01_policy_comparison.png"
    fig.savefig(out_path, bbox_inches="tight")
    plt.close(fig)
    return out_path


def plot_hourly_diurnal(con: duckdb.DuckDBPyConnection, out_dir: Path) -> Path:
    df = con.execute(
        """
        SELECT
            DATE_TRUNC('hour', dt.timestamp) AS sim_hour_ts,
            f.eviction_policy,
            COUNT(*) AS total_requests,
            ROUND(100.0 * SUM(f.is_cache_hit) / COUNT(*), 1) AS hit_rate_pct,
            ROUND((SUM(f.bytes_served) - SUM(f.backhaul_bytes)) / 1048576.0, 1) AS saved_mb
        FROM fact_chunk_delivery f
        JOIN dim_time dt ON f.time_key = dt.time_key
        GROUP BY DATE_TRUNC('hour', dt.timestamp), f.eviction_policy
        ORDER BY sim_hour_ts, f.eviction_policy;
        """
    ).df()

    base_ts = df["sim_hour_ts"].min()
    df["rel_hour"] = (df["sim_hour_ts"] - base_ts).dt.total_seconds() / 3600.0

    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(12.5, 7.2), sharex=True, gridspec_kw={"height_ratios": [1, 1.15]})

    for ax in (ax1, ax2):
        ax.axvspan(7, 10, color="#fef3c7", alpha=0.55, label="Peak Window (07–09, 17–22)" if ax is ax1 else None)
        ax.axvspan(17, 23, color="#fef3c7", alpha=0.55)

    req_df = df[df["eviction_policy"] == "lru"]
    ax1.fill_between(req_df["rel_hour"], req_df["total_requests"], color="#94a3b8", alpha=0.35)
    ax1.plot(req_df["rel_hour"], req_df["total_requests"], marker="o", linewidth=2, color="#334155", label="Hourly Requests")
    ax1.set_ylabel("Segment Requests / Hour")
    ax1.set_title("24-Hour Diurnal Traffic Demand (Morning Commute & Evening Prime Peaks)")
    ax1.legend(frameon=False, loc="upper left")

    for policy, label in [("video_aware", "Video-Aware"), ("lru", "LRU")]:
        sub = df[df["eviction_policy"] == policy]
        ax2.plot(
            sub["rel_hour"],
            sub["hit_rate_pct"],
            marker="o",
            linewidth=2.3,
            color=POLICY_COLORS[policy],
            label=f"{label} Hit Rate (%)",
        )
    ax2.set_ylim(0, 106)
    ax2.set_ylabel("Cache Hit Rate (%)")
    ax2.set_xlabel("Simulated Hour of Day (00:00 → 24h+ Tail Completion)")
    ax2.set_xticks(range(0, 27, 2))
    ax2.set_xticklabels([f"{h % 24:02d}:00" if h < 24 else f"+{h - 24:02d}:00" for h in range(0, 27, 2)])
    ax2.set_title("Hourly Cache Hit Rate Across Diurnal Load")
    ax2.legend(frameon=False, loc="lower left")

    fig.tight_layout()
    out_path = out_dir / "02_hourly_diurnal_traffic.png"
    fig.savefig(out_path, bbox_inches="tight")
    plt.close(fig)
    return out_path


def plot_content_hits_misses(con: duckdb.DuckDBPyConnection, out_dir: Path) -> Path:
    df = con.execute(
        """
        SELECT
            f.eviction_policy,
            dc.video_title || ' (' || dc.bitrate || 'p)' AS content_label,
            COUNT(*) AS total_requests,
            SUM(f.is_cache_hit) AS hits,
            COUNT(*) - SUM(f.is_cache_hit) AS misses,
            ROUND(100.0 * SUM(f.is_cache_hit) / COUNT(*), 1) AS hit_rate_pct
        FROM fact_chunk_delivery f
        JOIN dim_content dc ON f.content_key = dc.content_key
        GROUP BY f.eviction_policy, content_label
        ORDER BY total_requests ASC;
        """
    ).df()

    order = (
        df[df["eviction_policy"] == "lru"]
        .sort_values("total_requests", ascending=True)["content_label"]
        .tolist()
    )

    fig, axes = plt.subplots(1, 2, figsize=(14.5, 5.8), sharey=True)
    for ax, (policy, title) in zip(axes, [("lru", "LRU Baseline"), ("video_aware", "Video-Aware Policy")]):
        sub = df[df["eviction_policy"] == policy].set_index("content_label").loc[order].reset_index()
        y = range(len(sub))
        ax.barh(y, sub["hits"], color="#22c55e", label="Cache Hits")
        ax.barh(y, sub["misses"], left=sub["hits"], color="#f59e0b", label="Cache Misses")
        ax.set_yticks(list(y), sub["content_label"])
        ax.set_xlim(0, sub["total_requests"].max() * 1.18)
        ax.set_xlabel("Segment Requests")
        ax.set_title(title)
        for idx, row in sub.iterrows():
            ax.text(
                row["total_requests"] + 60,
                idx,
                f"{row['hit_rate_pct']:.1f}%",
                va="center",
                fontsize=8.5,
                fontweight="bold",
            )
    axes[1].legend(frameon=False, loc="lower right")
    fig.suptitle("Content Hit vs. Miss Distribution by Video Title & Bitrate Tier", fontsize=13, fontweight="bold", y=1.01)
    fig.tight_layout()
    out_path = out_dir / "03_content_hits_misses.png"
    fig.savefig(out_path, bbox_inches="tight")
    plt.close(fig)
    return out_path


def plot_viewer_dropoff(con: duckdb.DuckDBPyConnection, out_dir: Path) -> Path:
    df = con.execute(
        """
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
        start_counts AS (
            SELECT video_id, bitrate_tier, unique_viewers AS start_viewers
            FROM seg_viewers
            WHERE segment_num = 0
        )
        SELECT
            s.video_id,
            s.video_title,
            s.bitrate_tier,
            s.segment_num,
            ROUND(100.0 * s.unique_viewers / st.start_viewers, 1) AS retention_pct
        FROM seg_viewers s
        JOIN start_counts st
          ON s.video_id = st.video_id AND s.bitrate_tier = st.bitrate_tier
        ORDER BY s.video_id, s.bitrate_tier, s.segment_num;
        """
    ).df()

    fig, axes = plt.subplots(1, 3, figsize=(15, 4.6), sharey=True)
    for ax, (vid, title) in zip(axes, [("bunny", "Big Buck Bunny"), ("tears", "Tears of Steel"), ("sintel", "Sintel")]):
        sub_v = df[df["video_id"] == vid]
        for tier in ["low", "mid", "high"]:
            sub_t = sub_v[sub_v["bitrate_tier"] == tier]
            ax.plot(
                sub_t["segment_num"],
                sub_t["retention_pct"],
                linewidth=2.1,
                color=TIER_COLORS[tier],
                label=TIER_LABELS[tier],
            )
        ax.axvline(20, color="#94a3b8", linestyle="--", linewidth=1.1, label="Tail prune threshold (seg 20)" if vid == "bunny" else None)
        ax.set_title(title)
        ax.set_xlabel("Segment Index (6s chunks)")
        ax.set_ylim(0, 105)
    axes[0].set_ylabel("Viewer Retention (%)")
    axes[0].legend(frameon=False, fontsize=8.5, loc="upper right")
    fig.suptitle("Viewer Drop-Off Curves by Video & Bitrate Tier", fontsize=13, fontweight="bold", y=1.02)
    fig.tight_layout()
    out_path = out_dir / "04_viewer_dropoff_curve.png"
    fig.savefig(out_path, bbox_inches="tight")
    plt.close(fig)
    return out_path


def plot_genre_peak(con: duckdb.DuckDBPyConnection, out_dir: Path) -> Path:
    df = con.execute(
        """
        SELECT
            f.eviction_policy,
            dc.genre,
            CASE WHEN dt.is_peak = 1 THEN 'Peak (07–09, 17–22)' ELSE 'Off-Peak' END AS traffic_window,
            ROUND(100.0 * SUM(f.is_cache_hit) / COUNT(*), 1) AS hit_rate_pct,
            ROUND((SUM(f.bytes_served) - SUM(f.backhaul_bytes)) / 1073741824.0, 2) AS saved_gb
        FROM fact_chunk_delivery f
        JOIN dim_content dc ON f.content_key = dc.content_key
        JOIN dim_time dt ON f.time_key = dt.time_key
        GROUP BY f.eviction_policy, dc.genre, dt.is_peak
        ORDER BY dc.genre, dt.is_peak DESC, f.eviction_policy;
        """
    ).df()
    df["slice"] = (
        df["genre"].str.title()
        + "\n"
        + df["traffic_window"].map(lambda w: "Peak" if w.startswith("Peak") else "Off-Peak")
    )

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14.5, 5.2))
    sns.barplot(data=df, x="slice", y="hit_rate_pct", hue="eviction_policy", palette=POLICY_COLORS, ax=ax1)
    ax1.set_ylim(0, 114)
    ax1.set_xlabel("")
    ax1.set_ylabel("Cache Hit Rate (%)")
    ax1.set_title("Hit Rate by Genre & Peak Window")
    ax1.legend_.remove()
    for container in ax1.containers:
        ax1.bar_label(container, fmt="%.1f%%", fontsize=8, padding=3)

    sns.barplot(data=df, x="slice", y="saved_gb", hue="eviction_policy", palette=POLICY_COLORS, ax=ax2)
    ax2.set_ylim(0, df["saved_gb"].max() * 1.18)
    ax2.set_xlabel("")
    ax2.set_ylabel("Client Backhaul Saved (GB)")
    ax2.set_title("Backhaul Savings by Genre & Peak Window")
    handles, labels = ax2.get_legend_handles_labels()
    ax2.legend_.remove()
    for container in ax2.containers:
        ax2.bar_label(container, fmt="%.1fG", fontsize=8, padding=3)

    fig.legend(handles, ["LRU", "Video-Aware"], loc="upper center", bbox_to_anchor=(0.5, 0.96), ncol=2, frameon=False)
    fig.suptitle("Genre & Peak (07–09, 17–22) vs. Off-Peak Performance", fontsize=13, fontweight="bold", y=1.02)
    fig.tight_layout()
    out_path = out_dir / "05_genre_peak_performance.png"
    fig.savefig(out_path, bbox_inches="tight")
    plt.close(fig)
    return out_path


def generate_all_charts(db_path: Path = DEFAULT_DB, out_dir: Path = DEFAULT_OUT) -> list[Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    _configure_style()
    with duckdb.connect(str(db_path), read_only=True) as con:
        return [
            plot_policy_comparison(con, out_dir),
            plot_hourly_diurnal(con, out_dir),
            plot_content_hits_misses(con, out_dir),
            plot_viewer_dropoff(con, out_dir),
            plot_genre_peak(con, out_dir),
        ]


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate DuckDB warehouse charts.")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    args = parser.parse_args()
    paths = generate_all_charts(args.db, args.out)
    for p in paths:
        print(f"Generated chart: {p}")


if __name__ == "__main__":
    main()
