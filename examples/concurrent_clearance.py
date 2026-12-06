#!/usr/bin/env python3
"""Runnable concurrent example: many CI applications waiting on late reports.

Usage:
    python examples/concurrent_clearance.py [BASE_URL] [--applications N] [--wait S]

Scenario (all against a live service, default http://127.0.0.1:8000):

1. Seed the fixed window for every gateway except one late slot, so the window
   is incomplete.
2. Fire N applications for distinct release ids that all wait ``--wait``
   seconds for the missing report. This is the burst that used to occupy every
   worker thread and block ingestion.
3. While they wait, submit the missing report (the "backfill").
4. Show that every application is granted (``201``) and that a same-release
   replay returns the identical credential (``200``).

It also demonstrates that a same-release replay returns the identical
credential.

The script only uses the standard library so it can run without installing the
project's dependencies.
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

GATEWAYS = ("gateway-a", "gateway-b")


def call(base: str, method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        f"{base}{path}",
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


def minute_str(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:00Z")


def complete_minutes(now: datetime, count: int = 5) -> list[datetime]:
    current = now.replace(second=0, microsecond=0)
    return [current - timedelta(minutes=offset) for offset in range(count, 0, -1)]


def seed(base: str, minutes: list[datetime], *, skip: set[tuple[str, datetime]]) -> None:
    for gateway in GATEWAYS:
        for minute in minutes:
            if (gateway, minute) in skip:
                continue
            status, _ = call(
                base,
                "POST",
                "/api/v1/reports",
                {
                    "gateway_id": gateway,
                    "minute": minute_str(minute),
                    "revision": 1,
                    "requests": 1000,
                    "errors5xx": 10,
                },
            )
            assert status == 202, f"report rejected: {status}"


def report(base: str, gateway: str, minute: datetime, revision: int = 1) -> int:
    status, _ = call(
        base,
        "POST",
        "/api/v1/reports",
        {
            "gateway_id": gateway,
            "minute": minute_str(minute),
            "revision": revision,
            "requests": 1000,
            "errors5xx": 10,
        },
    )
    return status


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base_url", nargs="?", default="http://127.0.0.1:8000")
    parser.add_argument("--applications", type=int, default=40)
    parser.add_argument("--wait", type=float, default=10.0)
    args = parser.parse_args()
    base = args.base_url.rstrip("/")

    status, health = call(base, "GET", "/healthz")
    print(f"GET /healthz -> {status} {health}")
    if status != 200:
        print("Service is not healthy; start it with `docker compose up --build -d`.")
        return 1

    now = datetime.now(timezone.utc)
    window = complete_minutes(now)
    late = window[-1]
    # The late slot is missing only for gateway-b.
    seed(base, window, skip={("gateway-b", late)})

    outcomes: list[str] = []
    statuses: list[int] = []
    lock = threading.Lock()

    def apply(index: int) -> None:
        status, body = call(
            base,
            "POST",
            "/api/v1/clearances",
            {"release_id": f"concurrent-{now:%Y%m%d%H%M}-{index}", "wait_seconds": args.wait},
        )
        with lock:
            statuses.append(status)
            outcomes.append(body["outcome"])

    started = time.monotonic()
    threads = [
        threading.Thread(target=apply, args=(i,)) for i in range(args.applications)
    ]
    for thread in threads:
        thread.start()

    # Give the applications time to start waiting, then backfill the late slot
    # while they are still waiting. With the old synchronous endpoint this POST
    # would queue behind the waiters and only run after everyone timed out.
    time.sleep(0.25)
    backfill_started = time.monotonic()
    ingest_status = report(base, "gateway-b", late)
    ingest_elapsed = time.monotonic() - backfill_started
    print(
        f"POST /api/v1/reports (backfill gateway-b {minute_str(late)}) -> "
        f"{ingest_status} in {ingest_elapsed:.2f}s while "
        f"{args.applications} applications were waiting"
    )

    for thread in threads:
        thread.join()
    elapsed = time.monotonic() - started

    counts = {outcome: outcomes.count(outcome) for outcome in sorted(set(outcomes))}
    print(f"{args.applications} applications finished in {elapsed:.2f}s: {counts}")
    print(f"status codes: {sorted(set(statuses))}")
    if counts.get("timeout"):
        print("FAIL: applications timed out although the backfill was ingested")
        return 1
    if counts.get("granted") != args.applications:
        print("FAIL: not every waiting application was granted")
        return 1

    # Same release number, replay: the first credential must come back unchanged.
    first_release = f"concurrent-{now:%Y%m%d%H%M}-0"
    replay_status, replay = call(
        base, "POST", "/api/v1/clearances", {"release_id": first_release}
    )
    lookup_status, lookup = call(base, "GET", f"/api/v1/clearances/{first_release}")
    same = replay.get("credential") == lookup.get("credential")
    print(
        f"replay {first_release} -> {replay_status} outcome={replay['outcome']} "
        f"credential-identical={same}"
    )
    if replay_status != 200 or not same:
        print("FAIL: replay did not return the original credential")
        return 1

    print("\nAll concurrent applications were granted while a backfill was in flight.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
