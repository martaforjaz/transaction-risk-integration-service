"""Exercise the real HTTP -> PostgreSQL -> Kafka -> HTTP -> PostgreSQL path.

Run on the host with the isolated benchmark/lab.yaml overlay. No production schema
changes: the observer trigger is created for a run and removed on exit.
"""
import argparse
import asyncio
import json
import math
from pathlib import Path
from time import perf_counter
from uuid import uuid4

import aiohttp
import asyncpg

BASE = "http://127.0.0.1:18082/transactions"
DB = "postgresql://risk:risk@127.0.0.1:15432/risk"
ROOT = Path(__file__).resolve().parents[1]
OBSERVE = """
CREATE OR REPLACE FUNCTION bench_notify_decided() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('bench_commit', NEW.id::text);
    RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER bench_notify AFTER UPDATE ON transactions
    FOR EACH ROW WHEN (NEW.status='DECIDED')
    EXECUTE FUNCTION bench_notify_decided();
"""
CLEANUP = """
DROP TRIGGER IF EXISTS bench_notify ON transactions;
DROP FUNCTION IF EXISTS bench_notify_decided();
"""


def latency(values):
    ordered = sorted(values)
    return {f"p{p}_ms": round(1000 * ordered[math.ceil(len(ordered)*p/100)-1], 2)
            for p in (50, 95, 99)}


async def reconcile(db, ids, attempts=1):
    # A missing UUID, wrong amount, decision or extra committed attempt fails the run.
    errors = await db.fetchval("""
        SELECT count(*) FROM unnest($1::uuid[]) WITH ORDINALITY AS r(id,n)
        LEFT JOIN transactions t ON t.id=r.id
        WHERE t.id IS NULL OR t.status <> 'DECIDED' OR t.attempts <> $2 OR t.currency <> 'EUR'
           OR t.cents <> CASE WHEN (n-1)%2=0 THEN 1250 ELSE 70000 END
           OR t.decision <> CASE WHEN (n-1)%2=0 THEN 'ALLOW' ELSE 'REVIEW' END
        """, ids, attempts)
    if errors:
        raise RuntimeError(f"{errors} incorrect transactions out of {len(ids)}")


async def submit(session, identifier, index):
    amount = 1250 if index % 2 == 0 else 70000
    payload = {"id": identifier, "amountMinor": amount, "currency": "EUR"}
    async with session.post(BASE + "/gateway", json=payload, raise_for_status=True) as response:
        state = await response.json()
        if state["id"] != identifier or state["amountMinor"] != amount:
            raise RuntimeError("Intake response did not match the request")


async def trial(db, session, count, clients, rate, duplicate_every, window=0):
    ids = [str(uuid4()) for _ in range(count)]
    starts, accepted, decisions = {}, {}, {}
    completed = asyncio.Event()
    slots = asyncio.Semaphore(window) if window else None
    admission_wait = []
    duplicates = 0

    def on_commit(connection, pid, channel, identifier):
        nonlocal duplicates
        if identifier in starts:
            if identifier in decisions:
                duplicates += 1
                return
            decisions[identifier] = perf_counter()
            if slots is not None:
                slots.release()
            if len(decisions) == count:
                completed.set()

    await db.add_listener("bench_commit", on_commit)
    origin = perf_counter()

    async def send_slice(offset, indices, repeat=False):
        for index in indices[offset::clients]:
            if rate and not repeat:
                await asyncio.sleep(max(0, origin + index/rate - perf_counter()))
            key = ids[index]
            if not repeat:
                if slots is not None:
                    waiting = perf_counter()
                    await asyncio.wait_for(slots.acquire(), timeout=60)
                    admission_wait.append(perf_counter() - waiting)
                starts[key] = perf_counter()
            await submit(session, key, index)
            if not repeat:
                accepted[key] = perf_counter()

    try:
        await asyncio.gather(*(send_slice(i, range(count)) for i in range(clients)))
        await asyncio.wait_for(completed.wait(), timeout=180)
        elapsed = max(max(decisions.values()), max(accepted.values())) - origin
        replays = range(0, count, duplicate_every)
        await asyncio.gather(*(send_slice(i, replays, True) for i in range(clients)))
        await reconcile(db, ids)
        if duplicates:
            raise RuntimeError(f"Observed {duplicates} duplicate commit notifications")
    finally:
        await db.remove_listener("bench_commit", on_commit)

    result = dict(unique=count, clients=clients, target_rps=rate or "unpaced", replays=len(replays),
                validated=len(decisions), duplicate_notifications=duplicates,
                elapsed_s=round(elapsed, 4), decisions_per_s=round(count/elapsed, 2),
                intake=latency([accepted[k]-starts[k] for k in ids]),
                decision=latency([decisions[k]-starts[k] for k in ids]))
    if window:
        result.update(max_outstanding=window, client_wait=latency(admission_wait))
    return result


async def run(args):
    db = await asyncpg.connect(DB)
    results = []
    try:
        await db.execute(OBSERVE)
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as session:
            await trial(db, session, args.warmup, args.clients, 0, 5)
            for _ in range(args.rounds):
                data = await trial(db, session, args.count, args.clients, args.rate, 5, args.window)
                print(data, flush=True)
                results.append(data)
    finally:
        await db.execute(CLEANUP)
        await db.close()
    if args.output:
        args.output.write_text(json.dumps(results, indent=2)+"\n", encoding="utf8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--clients", type=int, default=32)
    parser.add_argument("--warmup", type=int, default=500)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--rate", type=int, default=0)
    parser.add_argument("--window", type=int, default=0,
                        help="Cap sent requests awaiting a decision. Zero disables the cap.")
    parser.add_argument("--output", type=Path)
    config = parser.parse_args()
    if min(config.count, config.clients, config.warmup, config.rounds) < 1 or min(config.rate, config.window) < 0:
        parser.error("Expected positive counts and a nonnegative rate and window")
    asyncio.run(run(config))
