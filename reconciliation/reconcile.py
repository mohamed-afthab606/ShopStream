import argparse
import json
import math
import time
from collections import Counter
from datetime import timezone
from pathlib import Path

from common.events import PRODUCTS, canonical, event_time, utcnow
from common.store import Store


def check(store, manifest):
    failures = []
    latencies = []
    expected = {e["event_id"]: e for e in manifest["events"]}
    partitions = {(e["user_id"], event_time(e).date()) for e in expected.values()}
    product_days = {(e["properties"]["product_id"], event_time(e).date()) for e in expected.values()}
    for event_id, event in expected.items():
        row = store.raw(event_id)
        if row is None:
            failures.append(f"Missing canonical event {event_id}")
        elif row.payload != canonical(event):
            failures.append(f"Canonical payload mismatch {event_id}")
        else:
            latencies.append((row.stored_at - row.received_at).total_seconds())
    for user, day in partitions:
        rows = list(store.execute(
            "SELECT * FROM events_by_user WHERE user_id=? AND event_day=?", (user, day)))
        wanted = {k for k, e in expected.items() if e["user_id"] == user and event_time(e).date() == day}
        if {r.event_id for r in rows} != wanted:
            failures.append(f"User partition set mismatch: {user}/{day}")
        feature = store.execute(
            "SELECT * FROM user_features WHERE user_id=? AND event_day=?", (user, day)).one()
        categories = {PRODUCTS[r.product_id]["category"] for r in rows if r.product_id}
        if feature is None or feature.interaction_count != len(wanted) or set(feature.categories or []) != categories:
            failures.append(f"Feature mismatch: {user}/{day}")
    for product, day in product_days:
        rows = list(store.execute(
            "SELECT event_id,event_type FROM events_by_product_day WHERE product_id=? AND event_day=?",
            (product, day)))
        wanted = {k for k, e in expected.items() if
                  e["properties"]["product_id"] == product and event_time(e).date() == day}
        if not wanted.issubset({r.event_id for r in rows}):
            failures.append(f"Missing product projection: {product}/{day}")
        counts = store.execute(
            "SELECT counts FROM product_counts_by_day WHERE event_day=? AND product_id=?",
            (day, product)).one()
        if counts is None or dict(counts.counts) != dict(Counter(r.event_type for r in rows)):
            failures.append(f"Product count mismatch: {product}/{day}")
    actual_dlq = []
    for location in manifest["expected_dlq"]:
        row = store.execute(
            "SELECT * FROM dead_letters WHERE topic=? AND partition_id=? AND kafka_offset=?",
            (location["topic"], location["partition"], location["offset"])).one()
        if row is None or row.payload != location["payload"] or not row.reason:
            failures.append(f"Missing/mismatched DLQ: {location}")
        else:
            actual_dlq.append(row.kafka_offset)
    # Small demo-only scan: catch unexpected dead letters for this isolated test run.
    all_dlq = [r for r in store.execute("SELECT * FROM dead_letters")
               if manifest["run_id"] in r.payload]
    if len(all_dlq) != len(manifest["expected_dlq"]):
        failures.append(f"Unexpected DLQ count for this run: {len(all_dlq)}")
    latencies.sort()
    return {
        "run_id": manifest["run_id"], "checked_at": utcnow().isoformat(),
        "passed": not failures, "failures": failures,
        "expected_unique": len(expected), "found_canonical": len(latencies),
        "expected_dlq": len(manifest["expected_dlq"]), "found_dlq": len(actual_dlq),
        "broker_to_canonical_p95_seconds": latencies[max(0, math.ceil(len(latencies) * .95) - 1)] if latencies else None,
        "broker_to_canonical_max_seconds": max(latencies) if latencies else None,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", default="/data/manifest.json")
    parser.add_argument("--output", default="/data/results.json")
    parser.add_argument("--timeout", type=int, default=240)
    parser.add_argument("--max-p95", type=float)
    args = parser.parse_args()
    manifest = json.loads(Path(args.manifest).read_text())
    if not manifest["complete"]:
        raise RuntimeError("Manifest is incomplete: simulation did not acknowledge every send")
    deadline = time.monotonic() + args.timeout
    store = Store()
    try:
        while True:
            result = check(store, manifest)
            if result["passed"] or time.monotonic() >= deadline:
                break
            print(f"Waiting: {len(result['failures'])} mismatches remain", flush=True)
            time.sleep(3)
    finally:
        store.close()
    if args.max_p95 is not None:
        result["max_p95_threshold_seconds"] = args.max_p95
        if result["broker_to_canonical_p95_seconds"] is None or result["broker_to_canonical_p95_seconds"] > args.max_p95:
            result["passed"] = False
            result["failures"].append("P95 persistence delay exceeds requested threshold")
    Path(args.output).write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))
    if not result["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
