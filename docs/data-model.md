# Cassandra query model

Replication factor is one for this local demo. No counters, secondary indexes or
`ALLOW FILTERING` queries are used. Cassandra timestamps have millisecond
precision; UUID text remains in clustering keys so simultaneous events do not
collide. Original canonical JSON preserves the full timestamp representation.

| Table | Query | Partition key | Clustering key |
| --- | --- | --- | --- |
| `events_by_id` | Fetch/deduplicate an immutable event ID | `event_id` | none |
| `events_by_user` | User's events on a UTC day, newest first | `(user_id,event_day)` | `event_time DESC,event_id ASC` |
| `events_by_product_day` | Product's events on a UTC day | `(product_id,event_day)` | `event_time,event_id` |
| `user_features` | User's daily interaction totals/categories, recent days first | `user_id` | `event_day DESC` |
| `product_counts_by_day` | Counts for products on a UTC day | `event_day` | `product_id` |
| `product_windows` | Finalized event-type windows for a product/day | `(product_id,window_day)` | `window_start,event_type` |
| `dead_letters` | Failed records by Kafka topic/partition | `(topic,partition_id)` | `kafka_offset` |
| `recommendations` | Ordered top-eight unseen products for a user | `user_id` | none |
| `pipeline_metrics` | Latest raw batch status | `job` | none |
| `processed_offsets` | Last completed raw offsets for a topic | `topic` | `partition_id` |

`events_by_id` uses `IF NOT EXISTS`. Its `payload` is the normalized JSON string
against which conflicting retries are compared. Duplicate IDs cannot overwrite
canonical fields. An event's `received_at` is the Kafka timestamp, and
`stored_at` is the first successful canonical insertion timestamp.

Raw projections and aggregates are not a multi-table transaction. Successful
micro-batch completion is the consistency boundary for the demo's reconciliation.
Never interpret a halfway-through snapshot as a final correctness result.

## Known scale limits

- Training scans the canonical table and gathers the tiny interaction dataset on
  the Spark driver before distributed co-occurrence computation and Parquet export.
- DLQ partitions and user feature history are unbounded here. A production design
  needs retention and extra bucketing.
- Metrics count the DLQ table; reconciliation scans it to detect unexpected test
  records. These are explicitly small-demo operations, not online scale patterns.
- User/day and product/day re-reads grow with traffic. Replace full recomputation
  with a carefully designed replay-safe aggregation architecture at scale.
- No TTL is applied to canonical IDs: arbitrarily delayed duplicate retries are
  recognized as long as the database is retained.
