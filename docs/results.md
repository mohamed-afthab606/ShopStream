# Results and reproducibility

## Windows Docker Desktop run

The API, Redpanda, Cassandra, and Spark images ran locally. A synthetic traffic
run processed 120 events and training wrote recommendations for three users.
The crash and replay experiment also passed both reconciliations with 121 unique
canonical events and 3 expected dead letters. The report recorded a broker to
canonical P95 of 41.876 seconds during the crash experiment. This includes
startup and interruption time and should not be treated as steady state latency.
Generated reports remain in the local `data/` directory.

## Packaging checks

Executed in the packaging environment (Windows, Python 3.12.10):

- 21 Python tests passed: schema validation, late raw events, collector ACK/failure
  behavior, malformed/oversized requests, retry repair, conflicting IDs and the
  co-occurrence reference implementation.
- Actual Spark 3.5.5 ranking was executed with a local Java 8 runtime and compared
  against the independent reference implementation: passed.
- The actual watermarked deduplication/append-window plan passed Spark's
  supported-operation analyzer (not a streaming execution test).
- Browser smoke checks passed with mocked event/recommendation/metrics responses:
  50-product rendering, all seven event types, search, cart, purchase, user
  switching, recommendations, no horizontal overflow at a 360-pixel viewport,
  and retrying the same event ID after a simulated 503 and page reload.
- PowerShell helper parsed successfully using PowerShell's parser.
- Compose configuration validated against the official Compose JSON schema.
- Python modules compiled successfully and `pip check` found no dependency conflicts.

One upstream Starlette/AnyIO deprecation warning was emitted by the unit tests.
Spark emitted expected Windows native-Hadoop/winutils warnings; the tested SQL
ranking operation still completed successfully. Docker runs Spark on Linux.

Docker is not installed in this environment. Therefore the following remain
**unverified here**:

- Image builds and simultaneous container execution.
- Native Kafka -> Spark -> Cassandra integration and crash recovery.
- Browser interactions against the live full stack.
- Actual watermark progression, state recovery and finalized window output.
- Parquet filesystem export and Cassandra model-write read-back.
- Resource consumption, throughput and end-to-end latency on the user's laptop.

The launcher and test scripts make these checks repeatable on that laptop;
their existence is not evidence that they have passed.

## Laptop correctness experiment

Run `verify` from the launcher/helper. Keep both `data/results-*.json` reports.
A successful report contains `passed: true`, matching expected/found canonical
and DLQ counts, and an empty `failures` list. Do not copy example values into
this document as if they were measurements.

The test checks one isolated run's exact user/day ID sets, canonical payloads,
presence of product projections, daily product counts against actual projection
rows, user feature totals/categories, and exact expected DLQ coordinates.
Unexpected DLQ entries containing the isolated run ID fail the run.
It repeats reconciliation after a captured Kafka-offset barrier following replay.

Malformed API requests are rejected before Kafka and do not enter the streaming
DLQ. The simulator deliberately bypasses the API only for negative broker-input
tests, including an event ID reused with a different payload.

## Latency definition

`broker_to_canonical_p95_seconds` uses nearest-rank P95 over:

```text
first canonical stored_at - Kafka received_at
```

It is not user click-to-render latency, final projection latency, or finalized
window latency. Event-time lateness is not mixed into this measurement. Producer
timestamps depend on clock agreement, so use the local synchronized environment.
The crash experiment includes downtime and is not a steady-state benchmark.

To enforce an explicit latency threshold after a complete correctness run:

```powershell
docker compose run --rm --no-deps -v "${PWD}\data:/data" api python -m reconciliation.reconcile --max-p95 15
```

This exits nonzero if measured P95 exceeds 15 seconds; 15 is an example acceptance
threshold, not a reported measurement.

## Observability definitions

- Batch processing events/sec = last raw batch input count / callback duration.
  Duplicate and bad inputs count as inputs. This is not a sustained traffic rate.
- Raw offset backlog = last broker offset minus last fully materialized raw
  offset per partition, floored at zero. It is a snapshot, not consumer-group
  committed-offset lag (Spark tracks its own offsets).
- DLQ total = number of durable rejected Kafka coordinates in Cassandra.
- An empty window table during idle input is not necessarily a failure: event
  time, not elapsed wall time, advances the watermark.

Record laptop RAM, WSL limits, cold/warm starts, traffic size, duration and the
exact command alongside any future benchmark. This package asserts no measured
events/sec, latency target, model-quality score or memory consumption.
