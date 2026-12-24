"""End-to-end fault replay using isolated Compose services and scheduled arrivals."""
import argparse
import asyncio
import json
from pathlib import Path
from random import Random
import subprocess
from time import perf_counter
from uuid import UUID, uuid4

import aiohttp
import asyncpg

from admission import check, ready
from feedback import FeedbackWindow
from incident import WINDOWS, fail_once
from latency_feedback import LatencyWindow
from scale import OBSERVE, ROOT, latency

CLIENTS = 4
LANES = 6
RATE = 1500
COUNT = 12000
PROJECT = "risk-rtt-" + uuid4().hex[:12]
URL = "http://127.0.0.1:38191/transactions/gateway"
POLICIES = ["fixed", "aimd", "latency"]


def compose(*args):
    subprocess.run(["docker", "compose", "-p", PROJECT, "-f", "compose.yaml",
                    "-f", "benchmark/compose.yaml", "-f", "benchmark/lab.yaml",
                    "-f", "benchmark/latency-lab.yaml", *args],
                   cwd=ROOT, check=True, timeout=150)


async def replay(db, session, policy, trial, count):
    # Fresh UUID namespace per trial. Low bits identify the fixed fault schedule.
    ids = [str(UUID(int=((trial + 1) << 96) | i)) for i in range(count)]
    ordinal = {key: i for i, key in enumerate(ids)}
    amounts = [1250 if (i // CLIENTS) % 2 == 0 else 70000 for i in range(count)]
    failed = [fail_once(i) for i in range(count)]
    gate_type = dict(fixed=None, aimd=FeedbackWindow, latency=LatencyWindow)[policy]
    gates = [gate_type(LANES) if gate_type else None for _ in range(CLIENTS)]
    arrivals = [iter(range(c, count, CLIENTS)) for c in range(CLIENTS)]
    starts = [0.] * count
    retries = [0] * count
    commits = {}
    duplicates = 0
    complete = asyncio.Event()

    def on_commit(conn, pid, channel, key):
        nonlocal duplicates
        if key not in ordinal:
            return
        i = ordinal[key]
        if i in commits:
            duplicates += 1
        else:
            commits[i] = perf_counter()
            if len(commits) == count:
                complete.set()

    async def post(i):
        body = {"id": ids[i], "amountMinor": amounts[i], "currency": "EUR"}
        async with session.post(URL, json=body) as r:
            data = await r.json()
            if r.status == 503:
                check(data == {"code": "CAPACITY_EXHAUSTED", "retryAfterMs": 15}, data)
                return True
            check(r.status in (200, 202) and data["id"] == ids[i] and
                  data["amountMinor"] == amounts[i] and data["currency"] == "EUR", data)
            return False

    async def lane(client):
        gate = gates[client]
        for i in arrivals[client]:
            due = origin + i / RATE
            if due > perf_counter():
                await asyncio.sleep(due - perf_counter())
            rng = Random(i)
            for attempt in range(32):
                if gate:
                    await gate.acquire()
                t = perf_counter()
                if not attempt:
                    starts[i] = t
                busy = await post(i)
                if policy == "latency":
                    gate.observe(busy, perf_counter() - t)
                elif gate:
                    gate.release(busy)
                if not busy:
                    break
                retries[i] += 1
                await asyncio.sleep(rng.uniform(0.015, min(0.25, 0.03 * 2**attempt)))
            else:
                raise RuntimeError(f"Retry budget exhausted for {ids[i]}")

    await db.add_listener("bench_commit", on_commit)
    try:
        origin = perf_counter()
        async with asyncio.timeout(120):
            await asyncio.gather(*(lane(c) for c in range(CLIENTS) for _ in range(LANES)))
            await complete.wait()
        elapsed = max(commits.values()) - origin
        # Repeat every fifth ID, outside the timed interval, with the same payload.
        async def repeat(c):
            for i in range(5*c, count, 5*CLIENTS):
                check(not await post(i), "Replay rejected")
        await asyncio.gather(*(repeat(c) for c in range(CLIENTS)))
        bad = await db.fetchval("""
            SELECT count(*) FROM unnest($1::uuid[], $2::bigint[], $3::boolean[]) r(id,cents,fault)
            LEFT JOIN transactions t USING(id)
            WHERE t.id IS NULL OR t.currency <> 'EUR' OR t.cents <> r.cents
               OR t.status <> 'DECIDED' OR t.attempts <> CASE WHEN fault THEN 2 ELSE 1 END
               OR t.decision <> CASE WHEN r.cents = 1250 THEN 'ALLOW' ELSE 'REVIEW' END
        """, ids, amounts, failed)
        check(not bad and not duplicates, (bad, duplicates))
        check(not await db.fetchval("SELECT count(*) FROM risk_slots WHERE transaction_id IS NOT NULL"),
              "Leaked slot")
        check(not await db.fetchval("SELECT count(*) FROM risk_outbox"), "Outbox not drained")
    finally:
        await db.remove_listener("bench_commit", on_commit)
    durations = [commits[i] - (origin + i/RATE) for i in range(count)]
    # Drain lag includes any queueing before a disturbed request reaches the HTTP API.
    drain = [round(1000*(max(commits[i] for i in range(lo, hi)) - (origin+(hi-1)/RATE)), 1)
             for lo, hi in WINDOWS if hi <= count]
    result = dict(trial=trial, policy=policy, decisions=len(commits), missing=count-len(commits),
                  invalid=bad, duplicate_commits=duplicates, replays=len(range(0, count, 5)),
                  risk_errors_retried=sum(failed), capacity_503=sum(retries),
                  capacity_retried_ids=sum(r > 0 for r in retries), elapsed_s=round(elapsed, 4),
                  decisions_s=round(count/elapsed, 2), scheduled_to_commit=latency(durations),
                  scheduled_to_send=latency([starts[i] - (origin+i/RATE) for i in range(count)]),
                  client_p99_ms=[latency(durations[c::CLIENTS])["p99_ms"] for c in range(CLIENTS)],
                  incident_drain_ms=drain, latency_cuts=sum(getattr(g, "latency_cuts", 0) for g in gates),
                  capacity_cuts=sum(getattr(g, "cuts", 0) for g in gates))
    print(trial, policy, result["decisions_s"], result["scheduled_to_commit"]["p99_ms"],
          result["capacity_503"], drain, result["latency_cuts"], flush=True)
    return result


async def run(output, rounds):
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as session:
        for port in [38192, 38193]:
            await ready(session, f"http://127.0.0.1:{port}/actuator", 128)
        db = await asyncpg.connect("postgresql://risk:risk@127.0.0.1:38190/risk")
        try:
            await db.execute(OBSERVE)
            # Let the worker finish assignment, then warm up both the JVM and the mock.
            await asyncio.sleep(4)
            await replay(db, session, "fixed", 0, 9000)
            results = []
            for j in range(rounds):
                offset = j % len(POLICIES)
                for policy in POLICIES[offset:] + POLICIES[:offset]:
                    results.append(await replay(db, session, policy, len(results)+1, COUNT))
                    output.write_text(json.dumps(dict(transactions=COUNT, offered_per_s=RATE,
                        clients=CLIENTS, lanes_each=LANES, windows=WINDOWS, runs=results),
                        indent=2) + "\n", encoding="utf-8")
        finally:
            await db.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    print("Test project", PROJECT, flush=True)
    try:
        compose("up", "-d", "--wait", "--no-build", "--pull", "never")
        asyncio.run(run(args.output, args.rounds))
    finally:
        compose("down", "-v", "--timeout", "5")
