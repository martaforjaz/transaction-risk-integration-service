# What should the API do when producers outrun the worker?

The earlier [credit-window experiment](pressure.json) relied on a cooperative sender observing database commits. Here the API enforces a shared limit on accepted work, even if callers know nothing about the queue. A second experiment asks whether ordinary clients can reduce retry traffic using HTTP responses alone.

## How a slot works

1. A new UUID and a free slot are claimed inside the same PostgreSQL transaction as the outbox write. A row-level lock and `SKIP LOCKED` prevent two concurrent writers from taking the same slot. The unique UUID constraint prevents a transaction from holding two slots.
2. If all eligible slots are occupied or locked, the entire insert rolls back. The API returns HTTP 503 with `{"code":"CAPACITY_EXHAUSTED","retryAfterMs":15}`. This JSON hint belongs to this API. It uses milliseconds. The response is not cached.
3. A repeated ID with the same payload returns its current state even at capacity. A conflicting payload still receives HTTP 409. A replay after exhausted risk evaluations must acquire capacity again.
4. The slot stays assigned during automatic business retries. The final decision or final dead-letter outbox write releases it in the same commit. An evaluation rollback preserves the slot. Restarting the API does not reset it.

The limit is optional. Use the **same** `RISK_MAX_PENDING` value on all API and worker JVMs sharing the database. The lab maps it from `MAX_PENDING`. Values 1 through 4096 enable admission. Zero leaves it disabled for compatibility. Drain existing work, including outstanding retries, before changing modes. An old worker that never releases slots can starve admissions. An old API can bypass the cap. This deployment model assumes coordinated upgrades.

The bound applies to active asynchronous evaluation cycles. It does not cap the transactions table, dead letters or the number of HTTP connections. A request rejected for capacity still reaches PostgreSQL. This protects downstream queue depth but does not by itself protect the database from an unrestricted request flood.

## How the comparison works

**Burst experiment.** The [nine measured runs](admission-bursts.json) use four Kafka consumers, eight partitions, a 128-row outbox batch, 24 HTTP clients and a local synthetic evaluator. Each mode appears once in every position across three blocks. Each trial restarts both JVMs and excludes 1,000 warm-up IDs. An interruption after the fifth recorded run required restarting the next trial. No partial batch contributes to the results. The resumed driver allowed four additional seconds for Kafka startup before warm-up.

**Client feedback experiment.** The [six additional runs](admission-feedback.json) keep the same JVMs warm with 128 slots. The fixed sender has 24 independent lanes. The optional [AIMD sender](feedback.py) starts with the same 24 lanes and bounds simultaneous HTTP calls. A capacity response halves the window, with at most one reduction per 50 ms. Successful requests add one permit per 100 ms without overload. The window never exceeds 24. A FIFO queue avoids favoring the most aggressive sender. It never reads the broker or the database to adjust its window.

Both clients retry only the explicit capacity response, preserve the original UUID and apply jittered exponential backoff from 15 to 250 ms. They give up after 32 attempts or 60 seconds per ID. Other HTTP errors fail the run. The service's own retry path for a failed risk evaluation is separate.

**Latency.** Each client starts its timer when it takes the next logical ID, before waiting for the optional client window or making the first HTTP request. The decision timer ends on the client's PostgreSQL commit notification. This counts all capacity retries and backoff. No 503 is counted as a fast success. Clients are closed-loop, so a slow request delays the next one in its lane. To show this cost, the results also report elapsed time for the entire batch and decision percentiles measured from batch start. `peak_ack_minus_decisions` is a client-side estimate. A commit can free a slot before its notification arrives, so this estimate can briefly exceed the server limit. The outage drill checks slot ownership directly in PostgreSQL.

**Correctness.** Each run alternates EUR 12.50 and EUR 700.00 with fresh UUIDs. After the timed phase the driver repeats one in five IDs, checks every row's UUID, amount, currency, decision and committed attempt count, verifies all slots were released, and checks the group's offset delta, lag and outbox. Retries after 503 are distinct from those post-run replays. The [outage test](admission-outage.json) also checks actual slot ownership and proves rejected IDs had no committed rows before and after an API restart.

**Limits.** This is a single-machine Docker experiment on a shared host, with one broker, one database, one API replica and one worker JVM. The load test does not establish a production capacity, a universal best limit or a hard latency guarantee. The elapsed time for a fixed batch and the latency of an individual ID answer different questions.

## Reproduce in a dedicated local lab

Follow the [lab setup](README.md) for Python dependencies and Docker Compose. Start with a fresh `risk-lab` project. The outage command pauses the worker and restarts the API. Do not point the driver at shared services.

```bash
lab() {
  docker compose -p risk-lab -f compose.yaml -f benchmark/compose.yaml -f benchmark/lab.yaml "$@"
}
export PARTITIONS=8 WORKERS=4 MAX_PENDING=128 SESSION_MS=10000
lab up -d --build
python benchmark/admission.py --outage --count 1000 --warmup 500 --output outage-local.json
python benchmark/admission.py --reconfigure --count 12000 --limits 0 128 512 128 512 0 512 0 128 --output bursts-local.json
python benchmark/admission.py --count 12000 --limits 128 --policies fixed aimd aimd fixed fixed aimd --output feedback-local.json
lab stop
python benchmark/verify_results.py
```

The optional [dashboard](observability/risk.json) graphs occupied slots, the configured cap and capacity responses. The verifier uses the published JSON files. The commands above write separate local results.

## Design references

- [Amazon Builders’ Library on load shedding](https://aws.amazon.com/builders-library/using-load-shedding-to-avoid-overload/) motivated measuring successful decisions separately from rejected attempts.
- [Netflix concurrency-limits](https://github.com/Netflix/concurrency-limits) describes concurrency windows and client-side additive increase with multiplicative decrease. The small Python controller here uses HTTP 503 as its congestion signal.
- [Amazon Builders’ Library on retries and jitter](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/) informed the bounded retry budget and randomized delays.
- [PostgreSQL row locking](https://www.postgresql.org/docs/17/sql-select.html#SQL-FOR-UPDATE-SHARE) explains why skipping locked rows is useful for competing workers. [HTTP 503](https://www.rfc-editor.org/rfc/rfc9110.html#section-15.6.4) describes temporary overload.
