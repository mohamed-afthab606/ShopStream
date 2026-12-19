from types import SimpleNamespace

import pytest

from common.events import canonical, utcnow
from common.store import Store
from simulator.simulate_traffic import make_event


class Result:
    def __init__(self, row):
        self.row = row

    def one(self):
        return self.row


class MemoryStore(Store):
    def __init__(self):
        self.events = {}
        self.users = set()
        self.products = set()
        self.fail_once = False

    def raw(self, event_id):
        return SimpleNamespace(payload=self.events[event_id])

    def execute(self, query, values=()):
        if "INSERT INTO events_by_id" in query:
            exists = values[0] in self.events
            if not exists:
                self.events[values[0]] = values[1]
            return Result(SimpleNamespace(applied=not exists))
        if "INSERT INTO events_by_user" in query:
            if self.fail_once:
                self.fail_once = False
                raise RuntimeError("Injected failure between canonical and projection writes")
            self.users.add(values[3])
        elif "INSERT INTO events_by_product_day" in query:
            self.products.add(values[3])
        else:
            raise AssertionError(query)
        return Result(None)


def test_replay_repairs_partial_write_and_does_not_duplicate():
    store = MemoryStore()
    event = make_event("a", "p001")
    store.fail_once = True
    with pytest.raises(RuntimeError):
        store.persist(event, utcnow())
    assert len(store.events) == 1 and not store.users
    store.persist(event, utcnow())
    store.persist(event, utcnow())
    assert store.users == store.products == {event["event_id"]}


def test_conflicting_id_cannot_overwrite_canonical_or_create_projection():
    store = MemoryStore()
    event = make_event("a", "p001")
    store.persist(event, utcnow())
    with pytest.raises(ValueError, match="different payload"):
        store.persist(dict(event, user_id="other"), utcnow())
    assert store.events[event["event_id"]] == canonical(event)
    assert len(store.users) == 1
