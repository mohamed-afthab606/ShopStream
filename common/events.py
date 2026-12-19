import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = json.loads((ROOT / "schemas/events/v1/event.schema.json").read_text())
VALIDATOR = Draft202012Validator(SCHEMA, format_checker=FormatChecker())
CATALOG = json.loads((ROOT / "storefront/products.json").read_text())
PRODUCTS = {p["id"]: p for p in CATALOG}


def utcnow():
    return datetime.now(timezone.utc)


def event_time(event):
    return datetime.fromisoformat(event["event_time"].replace("Z", "+00:00"))


def canonical(event):
    return json.dumps(event, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def validate(event, received_at=None):
    errors = sorted(VALIDATOR.iter_errors(event), key=lambda e: str(e.path))
    if errors:
        raise ValueError("; ".join(e.message for e in errors)[:1000])
    product = event["properties"].get("product_id")
    if product and product not in PRODUCTS:
        raise ValueError("Unknown product_id")
    if event_time(event) > (received_at or utcnow()) + timedelta(seconds=60):
        raise ValueError("event_time is more than 60 seconds in the future")
    return event


def parse(raw, received_at=None):
    return validate(json.loads(raw), received_at)


def bucket(event):
    timestamp = event_time(event)
    return timestamp.replace(second=0, microsecond=0)
