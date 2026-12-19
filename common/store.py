import json
import os
from collections import Counter
from datetime import timezone

from cassandra.cluster import Cluster

from common.events import PRODUCTS, canonical, event_time, utcnow


class Store:
    def __init__(self):
        self.cluster = Cluster([os.environ.get("CASSANDRA_HOST", "localhost")])
        try:
            self.session = self.cluster.connect("shopstream")
        except Exception:
            self.cluster.shutdown()
            raise
        self.prepared = {}

    def close(self):
        self.cluster.shutdown()

    def execute(self, query, values=()):
        if query not in self.prepared:
            self.prepared[query] = self.session.prepare(query)
        return self.session.execute(self.prepared[query], values)

    def raw(self, event_id):
        return self.execute("SELECT * FROM events_by_id WHERE event_id=?", (event_id,)).one()

    def persist(self, event, received_at):
        payload = canonical(event)
        product = event["properties"].get("product_id")
        timestamp = event_time(event)
        applied = self.execute(
            "INSERT INTO events_by_id (event_id,payload,user_id,event_time,received_at,"
            "stored_at,product_id,event_type) VALUES (?,?,?,?,?,?,?,?) IF NOT EXISTS",
            (event["event_id"], payload, event["user_id"], timestamp, received_at,
             utcnow(), product, event["event_type"]),
        ).one()
        if not applied.applied:
            existing = self.raw(event["event_id"])
            if existing.payload != payload:
                raise ValueError("event_id reused with a different payload")
        # Retried events MUST repair projections even when the canonical insert existed.
        self.execute(
            "INSERT INTO events_by_user (user_id,event_day,event_time,event_id,payload,"
            "product_id,event_type) VALUES (?,?,?,?,?,?,?)",
            (event["user_id"], timestamp.date(), timestamp, event["event_id"],
             payload, product, event["event_type"]),
        )
        if product:
            self.execute(
                "INSERT INTO events_by_product_day (product_id,event_day,event_time,event_id,"
                "event_type) VALUES (?,?,?,?,?)",
                (product, timestamp.date(), timestamp, event["event_id"], event["event_type"]),
            )

    def refresh(self, user_days, product_days):
        for user, day in sorted(user_days):
            rows = list(self.execute(
                "SELECT product_id FROM events_by_user WHERE user_id=? AND event_day=?",
                (user, day),
            ))
            categories = {PRODUCTS[r.product_id]["category"] for r in rows if r.product_id}
            self.execute(
                "INSERT INTO user_features (user_id,event_day,interaction_count,categories)"
                " VALUES (?,?,?,?)", (user, day, len(rows), categories),
            )
        for product, day in sorted(product_days):
            counts = Counter(r.event_type for r in self.execute(
                "SELECT event_type FROM events_by_product_day WHERE product_id=? AND event_day=?",
                (product, day),
            ))
            self.execute(
                "INSERT INTO product_counts_by_day (event_day,product_id,counts) VALUES (?,?,?)",
                (day, product, dict(counts)),
            )

    def dlq(self, topic, partition, offset, reason, raw):
        self.execute(
            "INSERT INTO dead_letters (topic,partition_id,kafka_offset,reason,payload)"
            " VALUES (?,?,?,?,?)", (topic, partition, offset, reason, raw),
        )

    def recommendations(self, user):
        return self.execute("SELECT * FROM recommendations WHERE user_id=?", (user,)).one()

    def metrics(self):
        return list(self.execute("SELECT * FROM pipeline_metrics"))

    def all_interactions(self):
        # Intentional full scan for a tiny, offline demo; not an online query pattern.
        for row in self.execute("SELECT user_id,product_id,event_type FROM events_by_id"):
            if row.product_id and row.event_type in {"product_view", "add_to_cart", "purchase"}:
                yield row.user_id, row.product_id
