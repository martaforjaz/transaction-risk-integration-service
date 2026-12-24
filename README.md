# Transaction Risk Integration Service

![Two transaction formats converge into one PostgreSQL record and a risk evaluation with a retry path.](figures/workflow.svg)

A Java 21 and Spring Boot integration service for two synthetic transaction feeds. PostgreSQL stores normalized transactions and a transactional outbox. Kafka delivers evaluation requests to a worker that calls a separate HTTP risk endpoint. Docker Compose runs all four services.

## Recovering from 1,152 failed risk calls

The worker retried all **1,152 deliberately failed risk calls** and completed each one on the second attempt. Across nine local runs, all **108,000 simulated payments** received the expected decision. The audit found **zero missing or duplicate decision notifications**, including after four clients resubmitted 21,600 completed IDs.

Each policy faced the same scheduled load of 1,500 IDs/s for eight seconds. The mock delayed 384 evaluations per run in two waves and failed 128 of those on the first attempt. The latency-aware sender adjusts its concurrency and briefly pauses new attempts based on observed HTTP round trips. None of the senders reads the internal queue.

### Does latency feedback help clients manage overload?

| Sender policy | Decisions/s | Scheduled arrival to decision p99 | Capacity 503s over 3 runs | First incident drain | Second incident drain |
| --- | ---: | ---: | ---: | ---: | ---: |
| Fixed | 799.34 | 7,040.02 ms | 19,281 | 3,082.7 ms | 6,398.2 ms |
| Reactive to HTTP 503 (AIMD) | 763.69 | 7,682.66 ms | 9,859 | 2,917.3 ms | 6,720.2 ms |
| Latency-aware AIMD | 853.51 | 6,070.84 ms | 10,281 | 2,764.8 ms | 6,159.8 ms |

**The latency policy remains experimental.** Compared with reactive AIMD, median throughput rose 11.8% and median p99 fell 21.0%, but the new policy won only one of the three paired rounds on those metrics and triggered 4.3% more capacity responses. Run order rotated and later trials were generally faster. Three rounds on shared hardware give limited evidence about the advantage.

Rates and times are medians of three trials. The 503 column counts rejected intake attempts, separate from the injected downstream failures. Each drain time spans the last scheduled arrival in an affected group through the last observed decision in that group. Latency includes the backlog before a sender can issue a request, so these times cannot be compared directly with the burst benchmark below.

[Experiment design and reproduction](benchmark/latency.md) · [All nine trials](benchmark/latency-results.json) · [Check the summaries](benchmark/verify_latency.py)

## Can the API stay responsive when work arrives too quickly?

**Across 108,000 synthetic transactions, a 128-slot limit cut median decision p95 by 95.6% while reducing throughput by 10.2%.** A 512-slot limit retained 97.6% of the unbounded throughput and reduced p95 by 89.8%. These [nine local runs](benchmark/admission-bursts.json) tested the same Java service with four Kafka consumers, eight partitions, 24 HTTP clients and fresh UUIDs.

| Server capacity | Decisions/s | Decision p95 | Decision p99 | Time for 12,000 IDs |
| --- | ---: | ---: | ---: | ---: |
| Unbounded | 1,178.82 | 6,381.04 ms | 6,446.27 ms | 10.18 s |
| 512 active IDs | 1,150.27 | 653.64 ms | 821.24 ms | 10.43 s |
| 128 active IDs | 1,058.97 | 281.70 ms | 515.81 ms | 11.33 s |

Each cell is the median of three bursts. Decision latency starts when a client takes its next ID and includes every HTTP retry and backoff through the PostgreSQL commit notification. The smaller limit keeps individual requests moving but takes longer to finish the entire batch. Every run checked each decision and amount, repeated 20% of IDs after completion and finished with zero duplicate notifications, Kafka lag, held slots or unpublished outbox entries. The 21,600 repeat submissions are separate from capacity retries.

### Can clients avoid retry storms?

In a [separate comparison](benchmark/admission-feedback.json) the server kept its 128 slots and both clients used the same jittered retry policy. One sender also halved HTTP concurrency on overload and gradually restored it on success. This adaptive sender reduced capacity responses **97.7%**, increased median throughput **30.4%** and reduced median decision p95 **47.5%**, including the time spent waiting for permission to send.

| Sender | HTTP 503 responses | IDs deferred at least once | Decisions/s | Decision p95 |
| --- | ---: | ---: | ---: | ---: |
| Fixed concurrency | 18,883 | 9,750 | 943.58 | 339.78 ms |
| Adaptive concurrency | 430 | 319 | 1,230.31 | 178.39 ms |

Each sender completed three 12,000-ID runs against the same warm JVMs. Counts cover all 36,000 IDs per sender. Rates and percentiles are medians across the three runs. Every decision matched the expected amount and outcome, including checks after another 14,400 replay requests.

**What happens when the worker stops?** The API reserves a durable PostgreSQL slot in the transaction that writes the outbox. If no slot is available, it rolls back and returns HTTP 503 with a retry hint. In a [worker outage drill](benchmark/admission-outage.json), the service accepted 128 of 1,000 IDs and deferred 872. All 128 reservations survived an API restart. The client retried the deferred IDs and all 1,000 were decided within 1.57 seconds of the worker resume request.

The [implementation and reproduction guide](benchmark/admission.md) explains the retry budget, coordinated configuration and limits of the measurements. The design draws on [Amazon’s load shedding guidance](https://aws.amazon.com/builders-library/using-load-shedding-to-avoid-overload/) and [Netflix’s concurrency-limits project](https://github.com/Netflix/concurrency-limits).

## What changed under load

**Eight consumers alone barely changed throughput.** The bottleneck was getting work from the outbox to Kafka. The optimized configuration claims up to 128 rows at a time, waits for the broker acknowledgements together, deletes the batch in one statement and polls every 15 ms. It also batches Kafka offset commits.

| Configuration | Decisions/s | Intake p95 | Decision p95 | Decision p99 |
| --- | ---: | ---: | ---: | ---: |
| [1 partition, 1 consumer, single-row relay](benchmark/sequential.json) | 113.76 | 12.52 ms | 8,126.78 ms | 8,473.72 ms |
| [8 partitions, 8 consumers, single-row relay](benchmark/parallel.json) | 113.27 | 14.07 ms | 8,183.07 ms | 8,512.79 ms |
| [8 partitions, 8 consumers, batched relay](benchmark/batched.json) | **1,128.41** | 18.32 ms | **554.07 ms** | **566.08 ms** |

Each cell is the median of three unpaced bursts of 1,000 fresh IDs from 32 HTTP clients. All 9,000 amounts and decisions matched the expected results, with one committed attempt per ID after 1,800 additional replay requests. The optimized configuration improved measured throughput **9.9×** and reduced decision p95 by **93.2%**. Intake p95 rose by 5.8 ms. The single-row modes use a 300 ms poll delay and per-record offset commits. The batched row changes several settings together, so the comparison cannot assign the entire improvement to one setting.

Under a [paced load of 500 submissions/s](benchmark/paced.json), the optimized service recorded a median **25.09 ms decision p95** and **37.63 ms p99** across three runs of 5,000 IDs each. The client clock starts before the HTTP request and stops when PostgreSQL delivers a commit notification. This includes the queue and the synthetic risk call. The [benchmark guide](benchmark/README.md) explains the methodology, hardware, failure drills and optional Grafana dashboard.

## How much traffic can the worker absorb?

In the first [100,000-ID stress run](benchmark/stress.json) the service delivered 1,121.46 decisions/s, but the decision p95 reached 66.15 seconds as submissions outpaced evaluation. A [second experiment](benchmark/pressure.json) measured broker offsets with and without client backpressure.

| 100,000 IDs per run | Decisions/s | Decision p95 | Decision p99 | Peak sampled Kafka lag |
| --- | ---: | ---: | ---: | ---: |
| Unbounded sender | 1,391.63 | 40,396.09 ms | 43,125.53 ms | 75,177 |
| At most 128 IDs awaiting a decision | 818.77 | 446.54 ms | 888.00 ms | 199 |

The bounded client waited for a decision before reusing each slot. Waiting before submission added a separate 96.15 ms p95. This reduced throughput and substantially reduced the backlog. Server-side admission was disabled for these two runs. Across both runs, the client checked 200,000 decisions and replayed 40,000 submissions with no duplicate decision notifications or extra committed attempts. Each run advanced the consumer group's committed offsets by exactly 100,000 and ended with zero lag and an empty outbox.

![Observed Kafka consumer lag for the unbounded and bounded clients, using different vertical scales](benchmark/pressure.png)

These are single-host trials with different fresh UUIDs, a single broker and a synthetic HTTP endpoint. Monitoring services started during the bounded run. The rate difference can reflect background load and warm-up as well as the window size.

## What happens during an outage?

| Fault in the local Compose stack | Verified decisions | Time from restart request |
| --- | ---: | ---: |
| Worker killed with SIGKILL, then 1,000 IDs submitted | 1,000 / 1,000 | 9.361 s |
| Kafka stopped while the API accepted 500 IDs | 500 / 500 | 3.516 s |
| PostgreSQL stopped with 500 accepted messages queued | 500 / 500 | 2.455 s |
| Risk endpoint unavailable through all three attempts, then replayed | 20 / 20 | 7.383 s |

All 2,000 IDs in the first three drills finished with one committed evaluation attempt each. Shortening the Kafka consumer session timeout from 45 to 10 seconds reduced the observed worker recovery time from [43.770 seconds](benchmark/initial-recovery.json) to [9.361 seconds](benchmark/failures.json). Each configuration was measured once. Shorter timeouts can trigger unnecessary rebalances if a worker pauses.

The first risk drill exposed a timing problem. A replay one second after container startup exhausted another three attempts for all 20 IDs. A [later replay](benchmark/early-replay.json) recovered all 20 on attempt seven. The new driver waits until a probe from the worker JVM confirms the endpoint is reachable. In the [repeat drill](benchmark/failures.json), readiness took 7.249 seconds and all 20 new IDs succeeded on attempt four. No automatic replay is triggered by the health endpoint itself.

## Delivery and recovery

```mermaid
flowchart LR
  A[Gateway and ledger] --> B[PostgreSQL transaction and outbox]
  B --> C[Kafka risk.evaluate]
  C --> D[Risk evaluation worker]
  D --> E[HTTP risk endpoint]
  D -->|One decision| B
  D -->|Delayed retry via outbox| B
  B -->|Attempts exhausted| F[Kafka risk.failed]
```

The API commits the intake row and its first outbox event together. The relay claims due rows with `FOR UPDATE SKIP LOCKED` and deletes a row only after Kafka acknowledges it. Kafka can deliver a message more than once. The consumer locks the transaction row and checks the expected attempt so repeated or stale events cannot create a second decision. A failed call schedules retries after one and two seconds by default. After three failed attempts, the worker writes an outbox event for `risk.failed`. The retry API can schedule a new cycle using the original transaction ID.

| Scenario | Behavior |
| --- | --- |
| Gateway sends integer minor units and ledger sends a decimal amount | Both adapters normalize to the same UUID, currency and minor-unit amount. |
| The same transaction arrives concurrently | The PostgreSQL primary key admits one record. Processing uses a row lock. |
| A UUID is reused with a different amount or currency | The API returns HTTP 409. |
| Risk service is unavailable | The worker persists the failed attempt and schedules a retry or emits a failure event. |
| Risk service becomes available | A scheduled retry can resume processing. The retry endpoint can replay an exhausted transaction. |

## Run locally

Requires Docker with Compose. The default demo runs the API and one consumer in the same JVM. Use the [isolated lab](benchmark/README.md) for the eight-consumer configuration, outage tests and optional dashboard.

```sh
docker compose up --build -d
curl -s -X POST http://localhost:8080/transactions/gateway \
  -H 'Content-Type: application/json' \
  -d '{"id":"01aa8308-0480-4633-a99d-ea00f2c337bc","amountMinor":1250,"currency":"EUR"}'
curl -s -X POST http://localhost:8080/transactions/ledger \
  -H 'Content-Type: application/json' \
  -d '{"reference":"01aa8308-0480-4633-a99d-ea00f2c337bc","total":"12.50","ccy":"EUR"}'
```

Both responses refer to the same record. Intake may return HTTP 202 before the worker commits a decision. Use `GET /transactions/{id}` to inspect its status and confirm that its final attempt count is one.

## Diagnose and replay a failed transaction

Use a fresh UUID if the demo has already been run on the same database volume.

```sh
docker compose stop risk
curl -s -X POST http://localhost:8080/transactions/gateway \
  -H 'Content-Type: application/json' \
  -d '{"id":"6bcffb62-6758-4bdf-8f8a-4cf55f443a18","amountMinor":70000,"currency":"EUR"}'
curl -s http://localhost:8080/transactions/6bcffb62-6758-4bdf-8f8a-4cf55f443a18
docker compose logs app
```

Wait until the status endpoint reports `FAILED` with three attempts, then inspect the failure topic and replay:

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic risk.failed --from-beginning --timeout-ms 5000
docker compose start risk
curl -s -X POST http://localhost:8080/transactions/6bcffb62-6758-4bdf-8f8a-4cf55f443a18/retry
curl -s http://localhost:8080/transactions/6bcffb62-6758-4bdf-8f8a-4cf55f443a18
```

The transaction eventually reaches `DECIDED` with `REVIEW` on attempt four. The original synchronous mode is available with `RISK_ASYNC=false`.

## Test

```sh
mvn verify
```

The integration suite starts PostgreSQL and Kafka with Testcontainers and exercises the HTTP API against a controlled risk endpoint. It checks concurrent intake, duplicate Kafka delivery, worker readiness, automatic recovery after stopping and restarting the Kafka listener, and manual replay after a failure event. Two PostgreSQL triggers inject one-time failures at the boundaries between systems. A failed outbox deletion after broker acknowledgement causes republication. A failed decision update after HTTP success causes the remote call to run again. Both paths must leave one committed decision. GitHub Actions runs the suite and validates the Compose files.

The service guarantees one committed decision per transaction UUID. An interruption after the remote request but before the database commit can cause a subsequent request to contact the risk service again. The API forwards the transaction UUID as an idempotency key. The synthetic risk service returns a deterministic decision and has no side effects.


## Historical polling benchmark

![Backlog growth and drain during a consumer restart](benchmark/worker-recovery.png)

A local Docker Compose benchmark runs ingress and the Kafka consumer in separate containers, with a synthetic risk endpoint. The API stays up while the consumer is stopped. Each run uses fresh transaction IDs. After decisions are observed, the driver resubmits 20% of the IDs and checks in PostgreSQL that each unique transaction is decided with exactly one evaluation attempt.

| Scenario | Target submissions/s | Unique decisions | Observed p95 (s) | End-to-end decisions/s |
| --- | ---: | ---: | ---: | ---: |
| Normal | 10 | 60 | 0.982 | 9.77 |
| Normal | 30 | 120 | 0.999 | 26.40 |
| Worker stopped, then restarted | 25 | 125 | 12.158 | 10.09 |

All **305 unique transactions** completed across the three measured scenarios. **61 repeated submissions** preserved the existing decisions. In the outage scenario, all **125 requests** were accepted while the worker was stopped. The last decision was observed **6.407 seconds from the restart request**, including container startup, consumer rejoin and the delay until the next database sample.

The script polls PostgreSQL. Latency runs from the client receiving HTTP acceptance to the first sample that observes a decision. Throughput divides completed transactions by elapsed time from the first send to the final observed decision. The recovery scenario includes the worker downtime in throughput and latency. These are measurements from one local run with a mock risk endpoint. [Raw measurements](benchmark/results.json).

If unfinished transactions rise, compare Kafka consumer lag with outbox depth. Rising consumer lag with a draining outbox points to work waiting at the consumer. Check consumer availability and rebalance logs, then check the upstream risk endpoint's response latency and errors if the consumer is active.

### Reproduce

Requires Docker Compose with support for the `!override` tag and Python 3.11+. The stack uses port 18080 and a separate Compose project.

```sh
docker compose -p risk-benchmark -f compose.yaml -f benchmark/compose.yaml up -d --build
# Wait for the application and worker to start.
python benchmark/load.py
python -m pip install matplotlib
python benchmark/plot.py
docker compose -p risk-benchmark -f compose.yaml -f benchmark/compose.yaml stop
```
