# ShopStream

A fully local learning project: a 50-product storefront, a FastAPI event collector,
Kafka API (Redpanda), Spark Structured Streaming, Cassandra, and Spark-trained
item co-occurrence recommendations. No cloud accounts or paid APIs are needed.

## Quick start

Install Docker Desktop or Docker Engine with Compose v2, then clone this
repository and open a terminal in the project directory. The first build needs
internet access and several GB of free disk space. The full stack uses Spark and
Cassandra, so allow ample memory. Start with the lightweight stage on constrained
machines.

```sh
docker compose up -d --build api
```

Open http://localhost:8000. To start the full pipeline and create recommendations
from synthetic traffic, run these commands from the same directory.

```sh
docker compose --profile pipeline up -d --build api streaming
docker compose run --rm --no-deps api python -m simulator.simulate_traffic
docker compose run --rm --no-deps api python -m reconciliation.wait_for_drain
docker compose --profile pipeline stop streaming
docker compose --profile batch run --rm --build batch
docker compose --profile pipeline up -d streaming
```

Refresh recommendations in the storefront. If training fails, restart streaming
with the last command and inspect the batch output. Stop the stack with
`docker compose --profile pipeline --profile batch down` to retain its volumes.
On Windows, [START.cmd](START.cmd) provides a menu for these operations.

To inspect stored data, open Cassandra's shell with
`docker compose exec cassandra cqlsh`, then run:

```sql
USE shopstream;
DESCRIBE TABLES;
SELECT * FROM events_by_id LIMIT 5;
SELECT * FROM user_features WHERE user_id = 'demo-alex';
SELECT * FROM recommendations WHERE user_id = 'demo-alex';
```

The API is bound to loopback for local use. See [the data model](docs/data-model.md)
for partition keys and [architecture](docs/architecture.md) for the write path.

## Verification status

The project runs locally with Docker Compose. Results depend on available memory
and network access during the first build.

- Local Python tests and an actual Spark recommendation check were run during
  packaging. See [validation details](docs/results.md).
- A Windows Docker Desktop run built the images, processed 120 synthetic events
  through Spark into Cassandra, and trained recommendations for three users.
  This is a functional demonstration. No sustained performance numbers are claimed.
- `verify` creates reports from your actual run. Keep these reports before
  making latency, restart-recovery, or correctness claims in your portfolio.
- **8 GB RAM is a constrained experiment, not a guaranteed full-stack minimum.**
  The lightweight UI stage should be tried first. Cassandra plus Spark may still
  exceed practical capacity under a 4 GB WSL limit.

## 1. Transfer and extract once

Use an organization-approved transfer method. This package contains only
synthetic data; do not add employer code, credentials, real customers or PII.

On your **personal laptop**:

1. Start Docker Desktop and wait until its engine is running.
2. Extract the ZIP somewhere local, outside OneDrive if possible.
   Example: `C:\Users\Hp\projects\shopstream`.
3. Make sure `START.cmd`, `docker-compose.yml` and this README are in that folder,
   not buried in another duplicate `shopstream` folder.
4. Double-click **[START.cmd](START.cmd)**.
5. Choose **1** for the lightweight stage first.
6. Open **http://localhost:8000**.

The launcher runs the included PowerShell helper with an execution-policy
override for that process only; it does not change your machine-wide policy.
Review scripts before running them. Do not use this to bypass work-laptop policy.
The launcher needs Windows PowerShell 5.1 or later.

**Do not run `pip install -r requirements.txt` to start the project.**
Docker installs service dependencies inside its images. Host Python, Java,
Node.js, Spark and Cassandra installations are not required.
Git is optional for running, but useful for tracking milestones.

### First build expectations

- Internet is required to download images, Python wheels and Spark's Kafka JARs.
- Allow several GB of free disk space (10+ GB headroom is sensible).
- Build time depends on your connection. The Spark image build executes a small
  Spark check and caches connector JARs, so it is slower than the API build.
- Cassandra's first start may take several minutes. Health checks wait for it.
- Do not close the terminal while a build is running.
- Each named image/dependency is pinned, but transitive Python dependencies and
  Docker tags are not a fully immutable supply-chain lock.

## 2. Lightweight stage: storefront -> API -> Kafka

Launcher option **1** starts only Redpanda, topic initialization and FastAPI.
It does **not** start Cassandra or Spark.

Browse products, switch users, search, add to cart, simulate a purchase, and
submit the synthetic newsletter form. There is no checkout/payment integration
and no email input.

Expected:

- The status strip says events were acknowledged by Kafka.
- Recommendations and metrics show **unavailable** until Cassandra is running.
  This is deliberate, not a hidden fallback.
- Browser retries retain the same event IDs in local storage. A server error
  keeps the queue for retry. Clear site storage only if you deliberately want
  to discard pending demo events.

To inspect a few raw events, open PowerShell in this folder:

```powershell
docker compose exec redpanda rpk topic consume shopstream.events.v1 -n 3
```

This command waits until three records are available. If you changed
`KAFKA_TOPIC`, use that name instead.

## 3. Full pipeline and one-command demo

Close heavy applications first. Keep Docker Desktop open.

- Choose launcher option **9** to start Cassandra and streaming without generating traffic.
- Or choose option **2** for the complete automated demo.

The demo:

1. Builds/starts the pipeline.
2. Produces 121 unique valid test events, including a two-day-old event.
3. Resends 10 event IDs and injects 3 bad/conflicting records directly into Kafka.
4. Force-stops the **ShopStream streaming container only**, then restarts it using
   the same durable checkpoints.
5. Reconciles canonical events, query projections, features, product counts and DLQ.
6. Replays every valid test event, waits for captured Kafka offsets to be processed,
   and reconciles again.
7. Sends 120 normal events through FastAPI for `demo-alex`, `demo-sam`, `demo-robin`.
8. Waits for raw ingestion, stops streaming, trains recommendations, exports
   Parquet, verifies predictions, and restarts streaming.

The crash is real, but the exact interruption point is scheduler-dependent.
It is not proof that every possible crash boundary was exercised. A separate
unit test injects a failure between canonical and projection writes.

When finished, select each demo user in the browser and click
**Refresh recommendations**. Products already interacted with are excluded.
No model for a new user is reported as `not_trained`, not disguised as a model.

### PowerShell alternative to the menu

Run from the extracted project folder:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\shopstream.ps1 demo
```

### Expected files on your laptop

| Path | Meaning |
| --- | --- |
| `data/manifest.json` | Acknowledged correctness-run inputs and expected DLQ offsets |
| `data/results-before-replay.json` | Measured post-restart raw correctness/latency |
| `data/results-after-replay.json` | Measured post-replay raw correctness/latency |
| `data/training/` | Spark Parquet export; a directory of part files, not one file |

Each new correctness run uses isolated users and overwrites these report paths.
Copy reports elsewhere if you want to retain multiple runs. Database/broker data
persists in Docker volumes. Ordinary stop/start does not delete it.

## 4. Daily commands

Use the launcher, or replace `status` below with an action from the table:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\shopstream.ps1 status
```

| Action | Purpose |
| --- | --- |
| `ui` | Lightweight UI + broker; first step |
| `pipeline` | Start all online services |
| `simulate` | Send normal demo-user traffic through the API |
| `verify` | Crash/replay correctness test and reports |
| `train` | Drain raw ingestion, pause Spark streaming, train/export, resume |
| `demo` | Verify + normal traffic + train |
| `test` | Unit tests inside the API image; needs internet for test dependencies |
| `status` | Containers and current Docker memory use |
| `logs` | Last 100 log lines from main services |
| `stop` | Stop/remove containers and network; retain volumes |
| `reset` | Delete this project's volumes only, after typing `RESET` |

Training should be done when you are not actively browsing. Events produced
while streaming is paused remain in Kafka and are ingested after it resumes;
they are intentionally not included in that training snapshot.

Do not run two launchers or multiple copies of the raw streaming job together.
This demo uses one writer for absolute-value aggregate materialization.

## 5. Memory plan and recovery

Your WSL configuration can begin with:

```ini
[wsl2]
memory=4GB
swap=2GB
```

WSL's memory budget is shared by all WSL distributions. Swap is slower disk-backed
memory, not extra physical RAM. Docker reporting around 3.65 GiB is plausible.

Configured per-service ceilings (not measured consumption):

| Service | Limit |
| --- | --- |
| Redpanda | 768 MiB, with a 512 MB broker allocation |
| Cassandra | 1200 MiB, 384 MB Java heap |
| API | 256 MiB |
| Spark streaming OR batch | 1400 MiB, 512 MB driver heap |

These ceilings nearly fill the WSL budget; Linux and initialization processes
also need memory. Builds can temporarily use more. The script builds the Spark
image before starting Cassandra on the first pipeline run.

If it struggles:

1. Use `status` and `logs`. An exit code of 137 often indicates a killed process;
   inspect `OOMKilled` rather than assuming.
2. In `.env`, set `ENABLE_WINDOWS=false` and run `pipeline` again. This keeps raw
   storage, exact daily counts, features and recommendations, but disables the
   second, watermarked Spark query.
3. Stop other Docker projects/unused WSL sessions yourself after saving work.
4. If it still cannot run reliably, stop at the UI stage and use a machine with
   more RAM for the full stack. Do not hide failures or inflate WSL limits until
   Windows starts thrashing.

```powershell
docker inspect shopstream-streaming-1 --format "{{.State.OOMKilled}}"
```

Container names may differ if you change the Compose project name.

## 6. Architecture and semantics

```text
Browser -> POST /events -> raw Kafka topic
                              |
                         Spark raw query
                         /             \
              Cassandra raw +       clean Kafka topic
              exact daily views          |
                                    Spark watermark query
                                          |
                                  finalized product windows

Cassandra canonical interactions -> Spark batch -> recommendations + Parquet
Browser <- GET /recommendations/{user_id} <- Cassandra
```

- FastAPI validates the shared JSON schema and acknowledges only Kafka delivery.
  It never writes Cassandra.
- Spark independently validates broker input. Invalid and conflicting events go
  to a Cassandra DLQ keyed by original Kafka coordinates.
- Canonical IDs use conditional inserts; retried projections use deterministic
  keys. Exact daily counts are recomputed, not incremented with unsafe counters.
- The clean topic contains only accepted, canonical payloads. It is at-least-once;
  the window query deduplicates IDs within its watermark.
- Valid old events are retained in raw data and exact daily views, even when they
  are too late for finalized event-time windows.
- Watermarks bound state; they do not guarantee all arbitrarily old events appear
  in window output. There is no claim of cross-system exactly-once transactions.

See [architecture](docs/architecture.md), [Cassandra query model](docs/data-model.md)
and [trade-offs](docs/design-decisions.md).

## 7. Watermarked windows

With `ENABLE_WINDOWS=true`, both queries run inside one local Spark process.
Windows are one minute long, with a default 30-second event-time watermark.

Window rows are **finalized**, not live counters. They appear only when later
product events advance the watermark beyond a window's end. Waiting on the wall
clock without producing more events does not advance it.

For a manual demonstration, run `simulate`, wait about two minutes, then run
`simulate` again. Inspect:

```powershell
docker compose exec cassandra cqlsh -e "SELECT * FROM shopstream.product_windows LIMIT 20;"
```

Run `raw` to resume the normal raw+window process after using the advanced
`windows` action. `windows` stops the normal process and runs only the window
query in the foreground using its existing checkpoint; Ctrl+C stops that job.
Do not run it concurrently with the normal process.

The raw reconciliation report deliberately does not certify watermark windows.
Their late-data policy is different; runtime verification of those windows is a
separate acceptance step.

## 8. Observability and inspection

The storefront's Pipeline pulse and `GET /metrics` expose:

- Last raw batch's input count, DLQ count, duration and completion timestamp.
- A calculated **batch processing rate**, not a sustained throughput benchmark.
- Raw Kafka offset backlog per partition using stored completion offsets.
- Total DLQ count (a small-demo full-table count).

Spark logs include query progress, event-time watermark, processing rates and
state/operator information. `data/results-*.json` measures broker-to-canonical
persistence delay; see [measurement definitions](docs/results.md).

```powershell
docker compose exec cassandra cqlsh -e "SELECT * FROM shopstream.user_features LIMIT 10;"
docker compose exec cassandra cqlsh -e "SELECT * FROM shopstream.recommendations LIMIT 10;"
docker compose exec cassandra cqlsh -e "SELECT * FROM shopstream.dead_letters LIMIT 10;"
```

## 9. Troubleshooting

| Symptom | Action |
| --- | --- |
| Docker command fails / cannot connect | Open Docker Desktop; confirm `docker version` has a Server section |
| Browser cannot connect | Run `ui`; inspect `logs`; use HTTP, not HTTPS |
| Port 8000 occupied | Set `API_PORT=8001` in `.env`, rerun `ui`, open port 8001 |
| Recommendations unavailable in UI-only stage | Expected; start `pipeline` |
| Recommendations `not_trained` | Send interactions, wait for ingestion, run `train`, refresh |
| API events return 503 | Broker delivery failed; IDs remain queued for retry; inspect logs |
| API events return 422 | Invalid schema; inspect error rather than silently discarding data |
| Cassandra unhealthy | Wait for first start; check memory and Cassandra logs |
| Spark connector download fails | Check internet/proxy access to Maven Central, then rerun the build |
| Spark exits / test times out | Inspect logs and OOM status; do not assume test success |
| Schema/checkpoint incompatible after editing | Use a new versioned checkpoint or explicit `reset` for demo data |
| Missing Kafka offsets after long shutdown | Seven-day topic retention may have expired; job fails explicitly |
| Report says manifest incomplete | Simulator failed part-way through; fix the error and run a fresh `verify` |
| Imported UI queue keeps rejecting an old event | Inspect error; clear site storage only to intentionally discard it |

No broker/Cassandra ports are published to Windows. Only the HTTP port is bound,
and only to loopback. This is a single-user, unauthenticated development stack:
do not expose it publicly or deploy it as a production system.

## 10. Tests and portfolio workflow

Unit tests without starting services:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\shopstream.ps1 test
```

Actual Spark algorithm/stream-plan check (build image first):

```powershell
docker compose --profile batch build batch
docker compose --profile batch run --rm --no-deps batch /app/streaming/check_algorithms.py
```

Optional host-side unit tests (Python 3.12):

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
.\.venv\Scripts\python -m pytest -q
```

Do not install the Spark test requirements on Windows just to run the demo.
Spark, its Java runtime and connectors are included in the Docker build.

After each milestone works, commit locally. Avoid adding `.env`, generated data,
or secrets; `.gitignore` already excludes these.

```powershell
git init -b main
git add .
git commit -m "Add ShopStream local data platform"
```

If Git asks for author identity, configure your own name and your chosen
GitHub/private commit email. Create/push to your personal GitHub only from an
approved device and with permission. No repository is created automatically.

## Scope and limitations

- Included: synthetic catalog, schema validation, durable raw dedup, DLQ, late
  raw events, restart/replay checks, live daily counts/features, watermarked
  windows, Spark co-occurrence ranking, Parquet, a UI dashboard and scripts.
- Not included: ALS, real payments, user authentication, production monitoring,
  high availability, replication beyond one node, or performance certification.
- Single-driver Cassandra writes and full-scan training are deliberate
  small-data choices, not a distributed high-throughput design.
- Dependencies/images are pinned to a compatible demonstration stack, not
  represented as the newest or production-hardened versions.
- Broker is **Redpanda implementing Kafka APIs**, not Apache Kafka. Replacing it
  also requires matching listeners, health checks, initialization and resource
  settings; it is not honestly a one-line image swap.
