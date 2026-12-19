"""Measure durable admission under pressure, including all capacity retries in client latency."""
import argparse
import asyncio
import json
import os
from pathlib import Path
from random import Random
from time import perf_counter
from uuid import uuid4

import aiohttp
import asyncpg

from failures import stack
from feedback import FeedbackWindow
from pressure import settle
from scale import BASE, CLEANUP, DB, OBSERVE, latency, reconcile

APP = "http://127.0.0.1:19091/actuator"
WORKER = "http://127.0.0.1:19092/actuator"


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


async def ready(session, endpoint, limit):
    async with asyncio.timeout(60):
        while True:
            try:
                async with session.get(endpoint + "/health") as response:
                    healthy = response.status == 200 and (await response.json())["status"] == "UP"
                if healthy:
                    async with session.get(endpoint + "/prometheus") as response:
                        lines = (await response.text()).splitlines()
                    actual = next((int(float(line.split()[1])) for line in lines
                                   if line.startswith("risk_admission_limit ")), 0)
                    check(limit == actual, f"Expected capacity {limit}, got {actual}")
                    return
            except aiohttp.ClientError:
                pass
            await asyncio.sleep(0.5)


async def attempt(session, ids, i, conflict=False):
    cents = (1250 if i % 2 == 0 else 70000) + int(conflict)
    payload = {"id": ids[i], "amountMinor": cents, "currency": "EUR"}
    async with session.post(BASE + "/gateway", json=payload) as response:
        if conflict:
            check(response.status == 409, "Conflicting duplicate should return 409")
            await response.read()
            return 0
        data = await response.json()
        if response.status == 503:
            check(data == {"code": "CAPACITY_EXHAUSTED", "retryAfterMs": 15}, "Unexpected 503")
            return data["retryAfterMs"] / 1000
        check(response.status in (200, 202) and data["id"] == ids[i]
              and data["amountMinor"] == cents and data["currency"] == "EUR", "Invalid intake response")
        return 0


async def post_all(session, ids, indices, clients, starts, acks, retries, on_ack, once=False, gate=None):
    async def lane(offset):
        rng = Random(42 + offset)
        for i in indices[offset::clients]:
            key = ids[i]
            starts.setdefault(key, perf_counter())
            async with asyncio.timeout(60):
                for retry in range(32):
                    if gate is not None:
                        await gate.acquire()
                    delay = 0
                    try:
                        delay = await attempt(session, ids, i)
                    finally:
                        if gate is not None:
                            gate.release(bool(delay))
                    if not delay:
                        acks[key] = perf_counter()
                        on_ack()
                        break
                    retries[i] += 1
                    if once:
                        break
                    # Keep the same UUID, honor the floor and jitter a capped exponential interval.
                    await asyncio.sleep(rng.uniform(delay, min(0.25, delay * 2 ** (retry + 1))))
                else:
                    raise RuntimeError(f"Retry budget exhausted for item {i}")
    await asyncio.gather(*(lane(n) for n in range(clients)))


async def check_paused(session, db, ids, accepted, limit):
    rows = await db.fetch("SELECT id, status FROM transactions WHERE id = ANY($1::uuid[])", ids)
    holders = await db.fetch("SELECT transaction_id FROM risk_slots WHERE transaction_id IS NOT NULL")
    check({str(r["id"]) for r in rows} == set(accepted) and all(r["status"] == "PENDING" for r in rows),
          "Rejected IDs were persisted or admitted IDs were missing")
    check({str(r["transaction_id"]) for r in holders} == set(accepted) and len(accepted) == limit,
          "Wrong permit ownership")
    known = next(i for i, key in enumerate(ids) if key in accepted)
    rejected = next(i for i, key in enumerate(ids) if key not in accepted)
    check(not await attempt(session, ids, known), "Replay rejected while full")
    await attempt(session, ids, known, conflict=True)
    check(await attempt(session, ids, rejected) > 0, "New ID admitted while full")


async def run_batch(db, session, count, clients, limit, outage=False, audit=True, policy="fixed"):
    ids = [str(uuid4()) for _ in range(count)]
    starts, acks, decisions = {}, {}, {}
    retries = [0] * count
    duplicates = 0
    peak = 0
    decided = asyncio.Event()

    def on_ack():
        nonlocal peak
        peak = max(peak, len(acks) - len(decisions))

    def on_commit(connection, pid, channel, key):
        nonlocal duplicates
        if key in starts:
            if key in decisions:
                duplicates += 1
            decisions[key] = perf_counter()
            if len(decisions) == count:
                decided.set()

    before = await settle(db) if audit else None
    await db.add_listener("bench_commit", on_commit)
    if outage:
        await stack("pause", "worker")
    origin = perf_counter()
    detail = {}
    gate = FeedbackWindow(clients) if policy == "aimd" else None
    try:
        remaining = range(count)
        if outage:
            try:
                await post_all(session, ids, remaining, clients, starts, acks, retries, on_ack, once=True)
                await check_paused(session, db, ids, acks, limit)
                await stack("restart", "app")
                await ready(session, APP, limit)
                await check_paused(session, db, ids, acks, limit)
                remaining = [i for i, key in enumerate(ids) if key not in acks]
                detail.update(accepted_while_paused=len(acks), deferred_while_paused=len(remaining),
                              persisted_after_restart=len(acks))
            finally:
                resumed = perf_counter()
                await stack("unpause", "worker")
        await post_all(session, ids, remaining, clients, starts, acks, retries, on_ack, gate=gate)
        if gate is not None:
            detail.update(minimum_window=gate.minimum, window_cuts=gate.cuts, window_growths=gate.increases)
        await asyncio.wait_for(decided.wait(), 180)
        end = max(max(decisions.values()), max(acks.values()))
        if outage:
            detail["seconds_from_resume_request"] = round(end - resumed, 4)
        async def replay_lane(lane):
            for i in range(lane * 5, count, clients * 5):
                check(not await attempt(session, ids, i), "Completed replay was rejected")
        await asyncio.gather(*(replay_lane(lane) for lane in range(clients)))
        await reconcile(db, ids)
        check(len(acks) == count and not duplicates, "Missing intake or duplicate commit")
        check(not await db.fetchval("SELECT count(*) FROM risk_slots WHERE transaction_id IS NOT NULL"),
              "Permit leak")
    finally:
        await db.remove_listener("bench_commit", on_commit)
    if audit:
        after = await settle(db)
        detail["kafka_records"] = after["committed"] - before["committed"]
        detail["final_lag"] = after["lag"]
        detail["final_outbox"] = after["outbox"]
        check(detail["kafka_records"] == count, "Missing or duplicate Kafka messages")
    elapsed = end - origin
    result = dict(limit=limit, policy=policy, unique=count, clients=clients, validated=len(decisions),
                  peak_ack_minus_decisions=peak,
                  replays=len(range(0, count, 5)), duplicate_notifications=duplicates,
                  deferred_ids=sum(n > 0 for n in retries), capacity_responses=sum(retries),
                  max_retries=max(retries), elapsed_s=round(elapsed, 4),
                  decisions_per_s=round(count/elapsed, 2),
                  intake=latency([acks[key] - starts[key] for key in ids]),
                  decision=latency([decisions[key] - starts[key] for key in ids]),
                  from_batch_start=latency([decisions[key] - origin for key in ids]), **detail)
    print(result, flush=True)
    return result


async def main(args):
    db = await asyncpg.connect(DB)
    output = []
    try:
        await db.execute(OBSERVE)
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as session:
            for limit in args.limits:
                if args.reconfigure:
                    os.environ.update(MAX_PENDING=str(limit), WORKERS="4", SESSION_MS="10000")
                    await stack("up", "-d", "--no-deps", "--no-build", "--force-recreate", "app", "worker")
                await ready(session, APP, limit)
                await ready(session, WORKER, limit)
                if args.reconfigure:
                    await asyncio.sleep(4)  # Let Kafka finish assignment before the excluded warm-up.
                if args.warmup:
                    await run_batch(db, session, args.warmup, args.clients, limit, audit=False)
                for policy in args.policies * args.rounds:
                    output.append(await run_batch(db, session, args.count, args.clients, limit, args.outage,
                                                  policy=policy))
                    if args.output:
                        args.output.write_text(json.dumps(output, indent=2)+"\n", encoding="utf8")
    finally:
        await db.execute(CLEANUP)
        await db.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limits", type=int, nargs="+", default=[128])
    parser.add_argument("--policies", choices=["fixed", "aimd"], nargs="+", default=["fixed"])
    parser.add_argument("--clients", type=int, default=24)
    parser.add_argument("--count", type=int, default=10000)
    parser.add_argument("--rounds", type=int, default=1)
    parser.add_argument("--warmup", type=int, default=1000)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--outage", action="store_true")
    parser.add_argument("--reconfigure", action="store_true",
                        help="Recreate the isolated app and worker containers for each capacity")
    args = parser.parse_args()
    if min(args.limits) < 0 or max(args.limits) > 4096 or min(args.count, args.clients, args.rounds) < 1:
        parser.error("Use positive counts and limits between 0 and 4096")
    if args.outage and (0 in args.limits or max(args.limits) >= args.count):
        parser.error("Outage test needs a positive limit below the batch size")
    asyncio.run(main(args))
