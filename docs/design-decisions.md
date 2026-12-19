# Design decisions

## Redpanda instead of Apache Kafka

Redpanda supports Kafka producer/consumer APIs without ZooKeeper and has a
single-node development mode. This is a resource-constrained local demo.
The README names the implementation accurately. The public broker image's
license and feature terms still apply; no enterprise-only feature is required.

## One API, no Cassandra writes

One process serves static assets, validates/collects events, reads recommendations
and exposes a small metrics snapshot. This reduces containers but couples read
availability and ingest process availability. Cassandra failure returns 503 for
reads rather than fabricated recommendation results.

## Two Kafka topics

The raw topic preserves input including bad messages. The clean topic contains
only payloads accepted by the raw canonicalization step. This prevents invalid
or conflicting IDs from contaminating window analytics. Topic publication and
Cassandra writes are not atomic; retries can duplicate clean messages.

## Persistent dedup versus watermarks

Canonical raw correctness is based on a Cassandra conditional insert plus
idempotent projection repair, not only a short-lived Spark state store.
Watermarks serve bounded event-time analytics, not permanent deduplication.
This distinction is important for two-day-late events and restarts.

## No Cassandra counters

Incrementing a counter in a retried `foreachBatch` would overcount. This demo
instead rereads affected small partitions and sets absolute aggregate values.
It deliberately trades throughput for understandable, testable recovery.

## Recommendations

Interactions are binarized per user/product: repeated views cannot dominate
co-occurrence. Pair strength counts distinct users who interacted with both
items. Candidate score is the sum of pair strengths with a user's seen items.
Already seen products are removed; ties use popularity then product ID.
Popularity fills sparse scores. A user without any training interactions gets
`not_trained`. Up to eight items are stored in ranked order.

The actual Spark result is compared against an independent small-data Python
reference during training, and Cassandra writes are read back. Training also
checks the Parquet export's row count.

## Resource and portability choices

One local Spark process, two processing cores, two shuffle partitions, bounded
micro-batches, no Spark UI, and staged training reduce overhead. This does not
prove the full stack fits comfortably on every 8 GB laptop.

Linux images supply Java and Spark; Windows only runs Docker Desktop and helper
scripts. The Python 3.12 host-test dependency includes `pyasyncore` because the
chosen Cassandra driver's Windows wheel lacks the native default event loop.

## Local-only trust boundary

There is no authentication/TLS in the internal development network. The only
published port is loopback HTTP. Do not bind it to all interfaces or use real
customer data. The browser deliberately has no free-text personal-data form.

## Intentionally deferred

ALS, model-quality evaluation against real purchase outcomes, production schema
migrations, multiple writers, multi-node failover, durable outbox transactions,
large-scale Cassandra connectors, and production observability are not claimed.
