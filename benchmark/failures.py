"""Destructive outage drill on the *local risk-lab stack only*; never run against shared data."""
import argparse
import asyncio
import json
import subprocess
from pathlib import Path
from time import perf_counter
from uuid import uuid4

import aiohttp
import asyncpg

from scale import BASE, DB, ROOT, reconcile, submit

COMPOSE = ["docker", "compose", "-p", "risk-lab", "-f", "compose.yaml",
           "-f", "benchmark/compose.yaml", "-f", "benchmark/lab.yaml"]


async def stack(*args):
    await asyncio.to_thread(subprocess.run, COMPOSE + list(args), cwd=ROOT, check=True, timeout=100)


async def wait_for(db, ids, status, attempts, timeout=100):
    deadline = perf_counter() + timeout
    while True:
        n = await db.fetchval("""SELECT count(*) FROM transactions
                              WHERE id=ANY($1::uuid[]) AND status=$2 AND attempts=$3""", ids, status, attempts)
        if n == len(ids):
            return
        if perf_counter() > deadline:
            raise TimeoutError(f"{n}/{len(ids)} in {status} on attempt {attempts}")
        await asyncio.sleep(0.1)


async def post(session, ids):
    async def lane(i):
        for index in range(i, len(ids), 32):
            await submit(session, ids[index], index)
    await asyncio.gather(*(lane(i) for i in range(32)))


async def replay(session, key):
    async with session.post(f"{BASE}/{key}/retry", raise_for_status=True) as result:
        await result.read()


async def wait_for_worker_health(session, expected):
    async with asyncio.timeout(60):
        while True:
            async with session.get("http://127.0.0.1:19092/actuator/health") as response:
                if (await response.json())["status"] == expected:
                    return
            await asyncio.sleep(0.5)


async def outage(session, component, size):
    ids = [str(uuid4()) for _ in range(size)]
    attempts = 4 if component == "risk" else 1
    db = await asyncpg.connect(DB)
    try:
        if component == "db":
            # Queue work without exposing it to consumers until the database is down.
            await stack("pause", "worker")
            try:
                await post(session, ids)
                await wait_for(db, ids, "PENDING", 0)
                async with asyncio.timeout(20):
                    while await db.fetchval("SELECT count(*) FROM risk_outbox WHERE transaction_id=ANY($1::uuid[])", ids):
                        await asyncio.sleep(0.1)
                await db.close()
                await stack("stop", "-t", "4", "db")
            finally:
                await stack("unpause", "worker")
            await asyncio.sleep(5)
        else:
            if component == "worker":
                await stack("kill", "-s", "SIGKILL", "worker")
            else:
                await stack("stop", "-t", "4", component)
            await post(session, ids)
            if component == "risk":
                await wait_for(db, ids, "FAILED", 3)
                await wait_for_worker_health(session, "DOWN")
            else:
                await wait_for(db, ids, "PENDING", 0)
            if component == "kafka":
                # Exceed the relay's acknowledgement timeout and verify no outbox deletion.
                await asyncio.sleep(6)
                n = await db.fetchval("SELECT count(*) FROM risk_outbox WHERE transaction_id=ANY($1::uuid[])", ids)
                if n != size:
                    raise RuntimeError(f"Only {n}/{size} events retained in the outbox")
    finally:
        restart = perf_counter()
        await stack("start", component)
        if not db.is_closed():
            await db.close()
    async with asyncio.timeout(30):
        while True:
            try:
                db = await asyncpg.connect(DB)
                break
            except (OSError, asyncpg.PostgresConnectionError, asyncpg.CannotConnectNowError):
                await asyncio.sleep(0.2)
    try:
        if component == "risk":
            await wait_for_worker_health(session, "UP")
            ready = perf_counter() - restart
            await asyncio.gather(*(replay(session, key) for key in ids))
        await wait_for(db, ids, "DECIDED", attempts)
        elapsed = perf_counter() - restart
        await reconcile(db, ids, attempts)
        row = {"outage": component, "validated": size, "committed_attempts_per_id": attempts,
               "seconds_from_start_request": round(elapsed, 3)}
        if component == "risk":
            row["seconds_until_ready"] = round(ready, 3)
        return row
    finally:
        await db.close()


async def main(args):
    results = []
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as session:
        for component, size in (("worker", 1000), ("kafka", 500), ("db", 500), ("risk", 20)):
            if args.only and component != args.only:
                continue
            row = await outage(session, component, size)
            print(row, flush=True)
            results.append(row)
            args.output.write_text(json.dumps(results, indent=2)+"\n", encoding="utf-8")
            await asyncio.sleep(2)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--only", choices=["worker", "db", "kafka", "risk"])
    parser.add_argument("--output", type=Path, default=ROOT / "benchmark/failures.json")
    asyncio.run(main(parser.parse_args()))
