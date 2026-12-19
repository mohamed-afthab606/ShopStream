import argparse
import json
import os
import random
import time
import uuid
from datetime import timedelta
from pathlib import Path

import requests
from confluent_kafka import Producer

from common.events import canonical, utcnow


def make_event(user, product, kind="product_view", when=None):
    return {
        "schema_version": 1, "event_id": str(uuid.uuid4()), "event_type": kind,
        "event_time": (when or utcnow()).isoformat(),
        "user_id": user, "session_id": str(uuid.uuid4()),
        "properties": {"product_id": product},
    }


def build_scenario(count=120, seed=42, run_id=None):
    rng = random.Random(seed)
    run_id = run_id or uuid.uuid4().hex[:12]
    events = []
    for i in range(count):
        user_index = i % 6
        # Shared preferences create co-occurrence, not purely uniform random noise.
        base = (user_index % 3) * 10
        product = f"p{base + rng.randint(1, 10):03}"
        events.append(make_event(f"test-{run_id}-{user_index}", product,
                                 rng.choice(["product_view", "add_to_cart", "purchase"])))
    events.append(make_event(f"test-{run_id}-0", "p001", when=utcnow() - timedelta(days=2)))
    conflict = dict(events[0], properties={"product_id": "p050"})
    invalid = dict(events[0], event_id=str(uuid.uuid4()), schema_version=99)
    bad = [f"not-json-{run_id}", canonical(invalid), canonical(conflict)]
    return {"run_id": run_id, "events": events, "bad_payloads": bad}


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data, indent=2))
    temporary.replace(path)


def send(producer, raw, key, topic):
    deliveries = []
    def delivered(error, message):
        if error:
            deliveries.append({"error": str(error)})
        else:
            deliveries.append({"topic": message.topic(), "partition": message.partition(),
                               "offset": message.offset()})
    producer.produce(topic, key=key, value=raw, on_delivery=delivered)
    left = producer.flush(15)
    if left or not deliveries or "error" in deliveries[0]:
        raise RuntimeError(f"Delivery failed: {deliveries}")
    return deliveries[0]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scenario", choices=["normal", "correctness"], default="normal")
    parser.add_argument("--count", type=int, default=120)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--manifest", default="/data/manifest.json")
    parser.add_argument("--replay", action="store_true")
    parser.add_argument("--api", default="http://api:8000")
    args = parser.parse_args()
    if args.count < 1:
        parser.error("--count must be positive")
    path = Path(args.manifest)
    topic = os.environ["KAFKA_TOPIC"]
    producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
                         "enable.idempotence": True, "delivery.timeout.ms": 10000})
    if args.replay:
        manifest = json.loads(path.read_text())
        for event in manifest["events"]:
            send(producer, canonical(event), event["user_id"], topic)
        print(f"Replayed {len(manifest['events'])} unchanged IDs", flush=True)
        return
    if args.scenario == "normal":
        rng = random.Random(args.seed)
        for i in range(args.count):
            user_index = i % 3
            user = ["demo-alex", "demo-sam", "demo-robin"][user_index]
            event = make_event(user, f"p{user_index * 8 + rng.randint(1, 12):03}",
                               rng.choice(["product_view", "add_to_cart", "purchase"]))
            response = requests.post(f"{args.api}/events", json=event, timeout=20)
            response.raise_for_status()
        print(f"Published {args.count} normal events through FastAPI", flush=True)
        return
    manifest = build_scenario(args.count, args.seed)
    manifest.update({"expected_dlq": [], "deliveries": [], "complete": False})
    save(path, manifest)
    for event in manifest["events"]:
        manifest["deliveries"].append(send(producer, canonical(event), event["user_id"], topic))
        save(path, manifest)
    for event in manifest["events"][:10]:
        send(producer, canonical(event), event["user_id"], topic)
    for raw in manifest["bad_payloads"]:
        location = send(producer, raw, manifest["events"][0]["user_id"], topic)
        manifest["expected_dlq"].append(dict(location, payload=raw))
        save(path, manifest)
    manifest["complete"] = True
    save(path, manifest)
    print(f"Published run {manifest['run_id']}: {len(manifest['events'])} unique valid, "
          f"{min(10, len(manifest['events']))} duplicates, 3 DLQ candidates", flush=True)


if __name__ == "__main__":
    main()
