"""Compare unbounded and credit-limited senders, sampling actual Kafka group offsets."""
import argparse
import asyncio
import json
from pathlib import Path
from time import perf_counter

import aiohttp
import asyncpg

from failures import COMPOSE
from scale import CLEANUP, DB, OBSERVE, ROOT, trial


async def offsets(db):
    process = await asyncio.create_subprocess_exec(
        *COMPOSE, "exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server", "kafka:9092", "--describe", "--group", "risk-worker",
        cwd=ROOT, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=45)
    if process.returncode:
        raise RuntimeError(stderr.decode())
    rows = [line.split() for line in stdout.decode().splitlines() if line.startswith("risk-worker ")]
    if {int(row[2]) for row in rows if row[1] == "risk.evaluate"} != set(range(8)):
        raise RuntimeError("Expected the eight-partition risk-lab worker group")
    committed, end, lag = [sum(int(row[index]) for row in rows) for index in (3, 4, 5)]
    if end - committed != lag:
        raise RuntimeError("Inconsistent Kafka offset snapshot")
    outbox = await db.fetchval("SELECT count(*) FROM risk_outbox")
    return dict(committed=committed, end=end, lag=lag, outbox=outbox)


async def settle(db):
    async with asyncio.timeout(90):
        while True:
            state = await offsets(db)
            if not state["outbox"] and not state["lag"]:
                return state
            await asyncio.sleep(1)


async def measure(db, observer, session, count, window):
    await trial(db, session, 500, 32, 0, 5)
    before = await settle(observer)
    start = perf_counter()
    samples = []
    done = asyncio.Event()

    async def sample():
        while not done.is_set():
            state = await offsets(observer)
            samples.append(dict(at_s=round(perf_counter() - start, 2), **state))
            try:
                await asyncio.wait_for(done.wait(), 3)
            except TimeoutError:
                pass

    async with asyncio.TaskGroup() as group:
        group.create_task(sample())
        try:
            result = await trial(db, session, count, 32, 0, 5, window)
        finally:
            done.set()
    after = await settle(observer)
    delivered = after["committed"] - before["committed"]
    if delivered < count:
        raise RuntimeError(f"Only {delivered} committed Kafka records for {count} decisions")
    result.update(kafka_records=delivered, max_sampled_lag=max(s["lag"] for s in samples),
                  before=before, after=after, samples=samples)
    print({k: v for k, v in result.items() if k != "samples"}, flush=True)
    return result


async def run(args):
    db = await asyncpg.connect(DB)
    observer = await asyncpg.connect(DB)
    try:
        await db.execute(OBSERVE)
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as session:
            results = []
            for window in args.windows:
                results.append(await measure(db, observer, session, args.count, window))
                args.output.write_text(json.dumps(results, indent=2)+"\n", encoding="utf-8")
    finally:
        await db.execute(CLEANUP)
        await db.close()
        await observer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--windows", type=int, nargs="+", default=[0, 128])
    parser.add_argument("--output", type=Path, default=ROOT / "benchmark/pressure.json")
    parser.add_argument("--count", type=int, default=100000)
    args = parser.parse_args()
    if args.count < 1 or min(args.windows) < 0:
        parser.error("Use a positive count and nonnegative windows")
    asyncio.run(run(args))
