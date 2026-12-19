# Architecture

```mermaid
flowchart LR
    UI[Browser / 50 synthetic products] -->|POST events| API[FastAPI]
    API -->|user_id key / broker acknowledgement| Raw[Redpanda raw topic]
    Raw --> SR[Spark raw micro-batches]
    SR -->|bad JSON / schema / conflicting ID| DLQ[Cassandra dead_letters]
    SR --> Canon[Cassandra events_by_id / conditional insert]
    Canon --> Views[User and product projections / daily features and counts]
    SR -->|only accepted immutable payloads| Clean[Redpanda clean topic]
    Clean --> SW[Spark watermark / bounded dedup / 1-minute windows]
    SW --> Windows[Cassandra finalized windows]
    Canon --> Batch[Spark co-occurrence batch]
    Batch --> Recs[Cassandra recommendations]
    Batch --> Parquet[Parquet export]
    Recs -->|read only| API
    API -->|GET recommendations| UI
```

The raw and window queries share one Spark session, each with its own durable
checkpoint. Batch training is a separate container scheduled while streaming is
paused. Only the API's loopback HTTP port is published.

## Write order and recovery

For each raw micro-batch:

1. Validate against the same schema used at the collector, using Kafka's record
   timestamp to reject event times more than 60 seconds into the future.
2. Invalid records are written under `(topic, partition, offset)` to the DLQ.
3. Conditional insert into canonical `events_by_id`: first payload wins.
4. Identical retries repair user/product projections. Conflicting IDs go to DLQ.
5. Recompute touched user/day features and product/day counts as absolute values.
6. Publish accepted immutable payloads into the clean Kafka topic and await ACK.
7. Write raw completion offsets and batch metrics.
8. Return successfully so Spark can commit its checkpoint.

Any infrastructure failure escapes the callback and fails the query. A restart
replays the micro-batch. This can expose intermediate partial writes temporarily;
it converges after a successful replay. The offsets barrier is used before
training and after duplicate replay so tests do not pass simply because old rows
already exist.

The raw job is the sole writer to raw materialized projections. Running competing
writers could overwrite newer absolute aggregates with older snapshots.

## Window semantics

The clean topic has no schema failures or conflicting canonical IDs. Replayed
clean messages retain their original event ID/time. Native Spark
`dropDuplicatesWithinWatermark` removes duplicates within bounded state. An
append-mode window aggregation finalizes counts once the event-time watermark
passes the window end. Its sink uses absolute counts and deterministic keys.

There are two stateful operators. Both are kept in append mode; the algorithm
check validates this actual plan with Spark's supported-operation checker.
That check is not equivalent to running Kafka/checkpoints/Cassandra end to end.

Old raw events are not discarded simply because their event time is behind the
analytics watermark. Raw/daily tables and finalized windows intentionally have
different lateness guarantees.
