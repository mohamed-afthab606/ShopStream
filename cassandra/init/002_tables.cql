USE shopstream;
CREATE TABLE IF NOT EXISTS events_by_id (
  event_id text PRIMARY KEY, payload text, user_id text, event_time timestamp,
  received_at timestamp, stored_at timestamp, product_id text, event_type text
);
CREATE TABLE IF NOT EXISTS events_by_user (
  user_id text, event_day date, event_time timestamp, event_id text,
  payload text, product_id text, event_type text,
  PRIMARY KEY ((user_id, event_day), event_time, event_id)
) WITH CLUSTERING ORDER BY (event_time DESC, event_id ASC);
CREATE TABLE IF NOT EXISTS events_by_product_day (
  product_id text, event_day date, event_time timestamp, event_id text,
  event_type text, PRIMARY KEY ((product_id, event_day), event_time, event_id)
);
CREATE TABLE IF NOT EXISTS user_features (
  user_id text, event_day date, interaction_count bigint, categories set<text>,
  PRIMARY KEY ((user_id), event_day)
) WITH CLUSTERING ORDER BY (event_day DESC);
CREATE TABLE IF NOT EXISTS product_counts_by_day (
  event_day date, product_id text, counts map<text, bigint>,
  PRIMARY KEY ((event_day), product_id)
);
CREATE TABLE IF NOT EXISTS product_windows (
  product_id text, window_day date, window_start timestamp, window_end timestamp,
  event_type text, event_count bigint,
  PRIMARY KEY ((product_id, window_day), window_start, event_type)
);
CREATE TABLE IF NOT EXISTS dead_letters (
  topic text, partition_id int, kafka_offset bigint, reason text, payload text,
  PRIMARY KEY ((topic, partition_id), kafka_offset)
);
CREATE TABLE IF NOT EXISTS recommendations (
  user_id text PRIMARY KEY, product_ids list<text>, trained_at timestamp
);
CREATE TABLE IF NOT EXISTS pipeline_metrics (
  job text PRIMARY KEY, batch_id bigint, input_count bigint, dlq_count bigint,
  duration_ms double, last_success timestamp
);
CREATE TABLE IF NOT EXISTS processed_offsets (
  topic text, partition_id int, kafka_offset bigint,
  PRIMARY KEY ((topic), partition_id)
);
