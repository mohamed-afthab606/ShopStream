import json
import logging
import os
import re
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from starlette.concurrency import run_in_threadpool

from common.events import PRODUCTS, ROOT, validate
from common.kafka import end_offsets, new_producer, publish_many
from common.store import Store

log = logging.getLogger("shopstream.api")
TOPIC = os.environ.get("KAFKA_TOPIC", "shopstream.events.v1")


@asynccontextmanager
async def lifespan(app):
    app.state.producer = new_producer()
    yield
    app.state.producer.flush(12)


app = FastAPI(title="ShopStream", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=ROOT / "storefront"), name="static")


@app.get("/")
def index():
    return FileResponse(ROOT / "storefront/index.html")


@app.get("/health")
def health():
    return {"status": "up", "note": "Process liveness only; /ready checks the broker"}


@app.get("/ready")
def ready(request: Request):
    try:
        metadata = request.app.state.producer.list_topics(TOPIC, timeout=5)
        topic = metadata.topics.get(TOPIC)
        if topic is None or topic.error:
            raise RuntimeError(f"Topic unavailable: {TOPIC}")
    except Exception as exc:
        log.exception("Broker readiness failed")
        raise HTTPException(503, "Broker unavailable; inspect API logs") from exc
    return {"status": "ready"}


def publish(producer, event):
    publish_many(producer, TOPIC, [event])


@app.post("/events", status_code=202)
async def events(request: Request):
    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > 16384:
            raise HTTPException(413, "Event exceeds 16 KiB")
    try:
        event = validate(json.loads(body))
    except (ValueError, UnicodeDecodeError) as exc:
        raise HTTPException(422, str(exc)) from exc
    try:
        await run_in_threadpool(publish, request.app.state.producer, event)
    except Exception as exc:
        log.exception("Event publication failed")
        raise HTTPException(503, "Kafka unavailable; retry the same event_id") from exc
    return {"event_id": event["event_id"], "status": "published"}


def read_store(action):
    store = None
    try:
        store = Store()
        return action(store)
    except Exception as exc:
        log.exception("Cassandra read failed")
        raise HTTPException(503, "Cassandra unavailable; start the pipeline stage") from exc
    finally:
        if store:
            store.close()


@app.get("/recommendations/{user_id}")
def recommendations(user_id: str):
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", user_id):
        raise HTTPException(422, "Invalid user_id")
    row = read_store(lambda store: store.recommendations(user_id))
    return {
        "user_id": user_id,
        "status": "trained" if row else "not_trained",
        "products": [PRODUCTS[p] for p in (row.product_ids or [])] if row else [],
        "trained_at": row.trained_at if row else None,
    }


@app.get("/metrics")
def metrics():
    def snapshot(store):
        jobs = []
        for row in store.metrics():
            item = dict(row._asdict())
            item["batch_processing_events_per_second"] = (
                row.input_count * 1000 / row.duration_ms if row.duration_ms else 0
            )
            jobs.append(item)
        offsets = {r.partition_id: r.kafka_offset for r in store.execute(
            "SELECT * FROM processed_offsets WHERE topic=?", (TOPIC,))}
        dlq = store.execute("SELECT COUNT(*) AS total FROM dead_letters").one().total
        return jobs, offsets, dlq
    jobs, offsets, dlq = read_store(snapshot)
    try:
        ends = end_offsets(TOPIC)
    except Exception as exc:
        log.exception("Kafka backlog query failed")
        raise HTTPException(503, "Broker unavailable for backlog measurement") from exc
    return {
        "jobs": jobs, "dlq_total": dlq,
        "raw_offset_backlog": {p: max(0, end - offsets.get(p, -1)) for p, end in ends.items()},
    }
