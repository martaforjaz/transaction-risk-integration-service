# Measuring transaction delivery and recovery

The lab splits intake and evaluation into two JVMs. Both can relay the shared PostgreSQL outbox. The API disables Kafka consumption. A single worker JVM can run several independent Kafka consumers, with one consumer per partition in the eight-way configuration. All decisions come from a deterministic HTTP endpoint. This is a local integration benchmark with simulated payments.

For the newer experiments with a shared server-side limit and adaptive clients, see [admission control and recovery](admission.md). Keep `MAX_PENDING=0` for the older experiments below.

## What the numbers measure

- The driver creates fresh UUIDs and alternates EUR 12.50 and EUR 700.00. It checks every intake response and every committed row against the expected amount, currency, decision, status and attempt count. A mismatch fails the run.
- A temporary PostgreSQL trigger publishes a notification on a transition to `DECIDED`. PostgreSQL delivers it after commit. A dedicated listener timestamps it on the client clock. This includes the network, queueing, evaluation, commit and notification overhead. The probe itself adds work. Run one driver at a time in the isolated lab.
- Intake latency runs from the start of the HTTP POST to the parsed response. Decision latency starts at the same point and ends at the notification. The calculation uses nearest-rank percentiles. Throughput divides the number of unique decisions by the time from the first send through the later of the final intake response and the last notification.
- After timing stops, the driver resubmits every fifth ID, checks for duplicate notifications and reconciles all original IDs with PostgreSQL. Replay traffic and 500 warm-up transactions per configuration are excluded from the measured rate. The Kafka integration tests also inject duplicate and stale events independently of the HTTP retries.
- The optional credit window lets each sender wait before submitting a new ID. The driver releases a credit when it observes a decision. `client_wait` measures this wait separately. Throughput includes the effect of waiting. Server admission is disabled in this experiment.
- The pressure test samples the real Kafka group with `kafka-consumer-groups.sh` and reads the outbox depth after each sample. It waits three seconds between CLI calls. The reported maximum is the highest observed offset lag, which can miss short spikes. Batched offset commits can also leave a gap after a decision. Before and after each measurement the driver requires zero lag and an empty outbox.

## Reproduce

Use Docker Compose with `!override` support, Python 3.11+ and a fresh, dedicated `risk-lab` project. The commands below run in Bash from the repository root. The recorded runs used a Windows host, Docker Desktop with 24 logical CPUs and about 62.5 GiB available to Docker, Java 21, Kafka 3.8, PostgreSQL 17, and Python 3.11. All three service configurations use the same code and mock. The comparison isolates configuration changes within the new implementation. It does not benchmark an old checkout against the new one.

```bash
python -m pip install -r benchmark/requirements.txt
lab() {
  docker compose -p risk-lab -f compose.yaml -f benchmark/compose.yaml -f benchmark/lab.yaml "$@"
}

# Start with one partition. Kafka cannot reduce the count on an existing topic.
export PARTITIONS=1 WORKERS=1 BATCH=1 POLL_MS=300 ACK_MODE=record
lab up -d --build
# Wait for app readiness and the worker's partition assignment after each startup.
lab logs --tail 15 worker
curl -fsS http://127.0.0.1:19091/actuator/health
curl -fsS http://127.0.0.1:19092/actuator/health
python benchmark/scale.py --output sequential-local.json

export PARTITIONS=8 WORKERS=8
lab up -d --no-deps app worker
# Wait until all eight consumers have partition assignments.
python benchmark/scale.py --output parallel-local.json

export BATCH=128 POLL_MS=15 ACK_MODE=batch
lab up -d --no-deps app worker
# Wait for assignment again.
python benchmark/scale.py --output batched-local.json
python benchmark/scale.py --count 100000 --rounds 1 --output stress-local.json
python benchmark/scale.py --count 5000 --rate 500 --rounds 3 --output paced-local.json
python benchmark/pressure.py --count 100000 --windows 0 128 --output pressure-local.json
```

The full stack uses port 18082 for transaction intake and 15432 for the lab database. The relay claims up to `BATCH` rows per transaction with `FOR UPDATE SKIP LOCKED`. It sends each message using the UUID as its Kafka key, waits for all acknowledgements, then deletes the batch in one SQL statement. Partial delivery can result in a replay of the whole batch. Row locks and expected attempt numbers protect the committed decision. The listener retries infrastructure failures without advancing the failed record's offset. Remote evaluation failures follow the bounded business retry policy.

### Outage drills

Run these in the dedicated lab only. The script kills the worker, stops the broker, pauses the worker to stage a database outage and stops the synthetic HTTP endpoint. It restores each affected container before proceeding. The broker drill verifies that every submitted ID remains in the outbox while Kafka is down. The database drill starts with work already accepted and published, so it tests consumer recovery rather than intake availability during a database outage.

```bash
python benchmark/failures.py --only worker --output worker-default.json
export SESSION_MS=10000
lab up -d --no-deps worker
# Wait for the new worker to join the group.
python benchmark/failures.py --output failures-local.json
```

Recovery time starts immediately before the Compose start request and ends when a PostgreSQL sample sees every expected row, including startup, reconnects and polling at 100 ms intervals. The risk service drill waits for three failed attempts and a DOWN worker health response. After restart, it waits for UP before requesting replay. The worker probes the risk endpoint from its own JVM, so the probe shares the evaluation client's DNS cache and network path. A shorter session timeout speeds up crash detection but increases the risk of rebalances during long pauses. The broker and database have one replica each. No test simulates disk loss, multiple availability zones or irreversible external side effects.

The original drills used a 45-second consumer session timeout. The first three results in [initial-recovery.json](initial-recovery.json) are transcribed from the live driver output. The early HTTP replay timed out waiting for success on attempt four. A separate follow-up replay reconciled the same 20 IDs on attempt seven, as recorded in [early-replay.json](early-replay.json). The updated script writes each completed drill immediately and waits for the health check before replay.

### Inspect the service

The application exposes Prometheus metrics and health on a separate management port. The lab binds the API and worker management endpoints to loopback ports 19091 and 19092. To start the optional monitoring stack, set `LAB_ADMIN_PASSWORD` to a local password first.

```bash
lab -f benchmark/monitoring.yaml up -d --no-deps prometheus grafana
curl -fsS http://127.0.0.1:19092/actuator/prometheus
```

Open the [Grafana dashboard](http://127.0.0.1:13000/d/risk-lab) or [Prometheus targets](http://127.0.0.1:19090/targets). The dashboard provides anonymous read-only access on loopback. Its evaluation p95 spans the risk call through database commit. The client driver measures the entire delivery path, including intake and queues. Rising outbox depth points to publication delays. If outbox depth stays low but consumer lag rises, check evaluator latency and worker assignments. Counter series appear after their first event.

```bash
lab -f benchmark/monitoring.yaml stop
```

### Check the published results

```bash
python benchmark/verify_results.py
python -m pip install matplotlib
python benchmark/plot_pressure.py
```

The verifier recomputes the configuration medians and checks the recorded counts, latency ordering, throughput arithmetic, offset deltas and final queue state. It performs consistency checks on the published summaries. Reproducing the underlying decisions requires running the live lab.

The [historical polling benchmark](load.py) uses a separate Compose project and an older latency definition. Direct comparisons with these measurements would mix different workloads and clocks.
