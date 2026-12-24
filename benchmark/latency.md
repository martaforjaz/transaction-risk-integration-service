# Four senders and intermittent risk failures

The question is whether a client can reduce overload by observing the duration of its own HTTP calls before the server runs out of permits. No policy can inspect the database, Kafka, or the other senders. PostgreSQL notifications are only used for scoring.

## Reproduce

Start in the repository root with Docker Compose 2.24.4 or later and Python 3.11. The script uses a fresh, randomly named Compose project. It needs free loopback ports 38190 through 38193 and removes its own volumes on exit. Keep the original results for comparison.

```sh
python -m pip install -r benchmark/requirements.txt
docker pull postgres:17-alpine
docker pull python:3.12-alpine
docker pull apache/kafka:3.8.0
docker build -t marta-rtt-lab:local .
python -m unittest discover -s benchmark -p "test*feedback.py"
python benchmark/latency_trial.py local-latency.json
python benchmark/verify_latency.py local-latency.json
```

Run `python benchmark/verify_latency.py` without arguments for the saved [per-run summaries](latency-results.json). It checks consistency and recomputes the table. Raw per-transaction timestamps are not archived.

## Experiment

- Four independent senders share one asyncio event loop and HTTP connection pool. Each has six lanes. Transaction `i` is scheduled at `i / 1500` seconds for sender `i % 4`. The 12,000 IDs in each trial have identical timing, customer assignment, alternating €12.50/€700 amounts and retry jitter seeds across policies. Fresh UUID namespaces prevent cross-run deduplication. This can change Kafka partition assignment.
- A fixed sender keeps all six lanes. The reactive sender uses the existing [AIMD window](feedback.py), halving concurrency on capacity errors and adding one slot after each 100 ms without overload. All three policies retry the same UUID after capacity errors using the same 15 ms minimum, jittered exponential backoff capped at 250 ms and 32-attempt ceiling.
- The [latency-aware policy](latency_feedback.py) adds two safeguards to AIMD. It subtracts one permit if median successful HTTP round-trip time exceeds 2 ms over a sampling period of at least 50 ms. After a capacity response it also pauses new entrants to that sender's queue for 1.5 times the rejected request's round trip, capped at 15 ms. Existing waiters may proceed. A separate pilot used a 5 ms threshold without the pause. The final settings were frozen before the nine measured runs. The experiment measures the two changes together.
- The [test endpoint](incident.py) delays first evaluations by 18 to 22 ms for zero-based ordinals 2000 through 2191 and 8000 through 8191. Every third affected call initially returns HTTP 503, giving 64 downstream failures per incident. The worker schedules a retry after 500 ms. These downstream errors are separate from the **capacity 503** responses observed by senders. Faults follow the requests, avoiding unequal exposure when one policy drains the queue faster.
- One local Docker stack uses PostgreSQL 17, a single Kafka broker, eight partitions, four worker consumers and 128 admission slots. Container CPU quotas sum to 5.9 cores. The client runs on the same shared Windows host. Exclude 9,000 warm-up IDs. Rotate policy order across three rounds so each policy runs once in each position.

## Scoring and limits

Decision latency starts at the scheduled arrival, including any waiting for a free lane, client-side delay, retries, queueing and the final PostgreSQL commit notification. The p99 is the nearest-rank percentile over the trial. Throughput is completed decisions divided by seconds from the first scheduled arrival through the last observed decision. Incident drain time starts at the last scheduled arrival in each affected group and ends when all 192 decisions for that group have been observed. It includes existing backlog and does not measure full service recovery or a return to a latency target.

After timing, each trial resubmits 2,400 IDs, then checks every ID, amount, currency, outcome, committed attempt count and outstanding slot, plus an empty outbox. A missing or duplicate decision notification fails the run. These checks cannot establish that a non-idempotent external service could never be called twice.

This is sustained overload with an eight-second arrival trace, synthetic decisions and a single host. Intake round-trip time can be a poor proxy for worker congestion in an asynchronous system. Three repetitions on shared hardware do not establish production capacity or a statistically reliable difference between close results.
