#!/usr/bin/env python3
"""Deterministic scale-up NDJSON generator (50k, 100k, 1M) for SaaS Product Analytics."""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

EVENT_NAMES = ("login", "feature_used", "page_view", "settings_updated", "logout")
PLANS = ("free", "premium", "enterprise")
REGIONS = ("IN-KA", "IN-AP", "US-NY", "US-CA", "GB-LND", "SG-01")
SEGMENTS = ("startup", "individual", "smb", "enterprise")
FEATURES = (
    "analytics_dashboard",
    "billing_settings",
    "dashboard_view",
    "data_export",
    "export_report",
    "integrations",
    "invite_team",
    "workflow_automation",
)
APP_VERSIONS = ("2.1.0", "2.2.0", "2.3.0")
DEVICE_TYPES = ("web", "desktop", "mobile")

EXISTING_USERS = list(range(2001, 2551))  # 550 existing users from B1-B7

SCALE_BATCHES = {
    "50k": {
        "batch_tag": "b008_50k",
        "filename": "events-50k_B08_scale.ndjson",
        "batch_num": 8,
        "total_rows": 50_000,
        "metric_date": datetime(2024, 1, 15, 0, 0, 0, tzinfo=timezone.utc),
        "user_nums": EXISTING_USERS + list(range(3001, 3451)),  # 1,000 DAU (450 new)
    },
    "100k": {
        "batch_tag": "b009_100k",
        "filename": "events-100k_B09_scale.ndjson",
        "batch_num": 9,
        "total_rows": 100_000,
        "metric_date": datetime(2024, 1, 16, 0, 0, 0, tzinfo=timezone.utc),
        "user_nums": EXISTING_USERS + list(range(3001, 4451)),  # 2,000 DAU (1,000 new)
    },
    "1m": {
        "batch_tag": "b010_1m",
        "filename": "events-1m_B10_scale.ndjson",
        "batch_num": 10,
        "total_rows": 1_000_000,
        "metric_date": datetime(2024, 1, 17, 0, 0, 0, tzinfo=timezone.utc),
        "user_nums": EXISTING_USERS + list(range(3001, 7451)),  # 5,000 DAU (3,000 new)
    },
}


def user_state(user_num: int, batch_num: int) -> tuple[str, str, str]:
    plan = PLANS[(user_num * 31 + batch_num * 17) % len(PLANS)]
    region = REGIONS[(user_num * 13) % len(REGIONS)]
    segment = SEGMENTS[(user_num * 7) % len(SEGMENTS)]
    return plan, region, segment


def generate_batch(spec: dict, output_dir: Path) -> Path:
    output_dir.mkdir(parents=True, exist_ok=True)
    out_path = output_dir / spec["filename"]

    batch_tag = spec["batch_tag"]
    batch_num = spec["batch_num"]
    total_rows = spec["total_rows"]
    base_ts: datetime = spec["metric_date"]
    user_nums: list[int] = spec["user_nums"]
    num_users = len(user_nums)

    assert total_rows % num_users == 0, "total_rows must divide evenly across active users"
    events_per_user = total_rows // num_users
    step_seconds = 86_400 // events_per_user  # strictly unique second-level timestamps per user

    width = len(str(total_rows))
    seq = 0

    with out_path.open("w", encoding="utf-8", buffering=1024 * 1024, newline="\n") as f:
        for u_idx, unum in enumerate(user_nums):
            user_id = f"u_{unum}"
            plan, region, segment = user_state(unum, batch_num)
            user_offset_sec = u_idx % step_seconds

            for e_idx in range(events_per_user):
                seq += 1
                ts = base_ts + timedelta(seconds=e_idx * step_seconds + user_offset_sec)
                event_name = EVENT_NAMES[(unum + e_idx) % len(EVENT_NAMES)]

                if event_name == "feature_used":
                    props = {
                        "feature_name": FEATURES[(unum + e_idx) % len(FEATURES)],
                        "latency_ms": 20 + ((seq * 7) % 180),
                    }
                else:
                    props = {"latency_ms": 15 + ((seq * 5) % 120)}

                record = {
                    "event_id": f"evt_{batch_tag}_{seq:0{width}d}",
                    "user_id": user_id,
                    "event_ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "event_name": event_name,
                    "plan": plan,
                    "region": region,
                    "user_segment": segment,
                    "properties": props,
                    "app_version": APP_VERSIONS[seq % len(APP_VERSIONS)],
                    "device_type": DEVICE_TYPES[(unum + e_idx) % len(DEVICE_TYPES)],
                    "schema_version": "2.0",
                }
                f.write(json.dumps(record, separators=(",", ":")) + "\n")

    size_mb = out_path.stat().st_size / (1024 * 1024)
    print(f"Generated {out_path} | rows={seq:,} | users={num_users:,} | size={size_mb:.2f} MB")
    return out_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate 50k, 100k, and 1M scale NDJSON files.")
    parser.add_argument(
        "--tier",
        choices=("50k", "100k", "1m", "all"),
        default="all",
        help="Which scale tier(s) to generate (default: all).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("scale_events"),
        help="Directory to write generated NDJSON files.",
    )
    args = parser.parse_args()

    tiers = ("50k", "100k", "1m") if args.tier == "all" else (args.tier,)
    for tier in tiers:
        generate_batch(SCALE_BATCHES[tier], args.output_dir)


if __name__ == "__main__":
    main()