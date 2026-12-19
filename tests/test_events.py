import copy
from datetime import timedelta

import pytest

from common.events import canonical, parse, utcnow, validate
from simulator.simulate_traffic import build_scenario, make_event


def test_valid_old_events_are_kept_for_raw_storage():
    event = make_event("test", "p001", when=utcnow() - timedelta(days=20))
    assert parse(canonical(event)) == event


@pytest.mark.parametrize("change", [
    {"schema_version": 2},
    {"event_id": "not-a-uuid"},
    {"user_id": "invalid user"},
    {"properties": {}},
    {"properties": {"product_id": "p999"}},
    {"properties": {"product_id": "p001", "email": "not-collected"}},
    {"event_time": "2026-12-12T12:00:00"},
    {"event_time": (utcnow() + timedelta(minutes=2)).isoformat()},
])
def test_invalid_contract_is_rejected(change):
    event = make_event("test", "p001")
    event.update(change)
    with pytest.raises(ValueError):
        validate(event)


def test_canonical_payload_does_not_depend_on_key_order():
    event = make_event("test", "p001")
    assert canonical(event) == canonical(dict(reversed(list(event.items()))))


def test_scenario_contains_late_and_conflicting_events():
    scenario = build_scenario(12, run_id="example")
    assert len({e["event_id"] for e in scenario["events"]}) == 13
    for event in scenario["events"]:
        validate(event)
    with pytest.raises(ValueError):
        parse(scenario["bad_payloads"][0])
    with pytest.raises(ValueError):
        parse(scenario["bad_payloads"][1])
    conflict = parse(scenario["bad_payloads"][2])
    assert conflict["event_id"] == scenario["events"][0]["event_id"]
    assert canonical(conflict) != canonical(scenario["events"][0])
