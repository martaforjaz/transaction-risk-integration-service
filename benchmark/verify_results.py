"""Check committed raw measurements and recompute the reported configuration medians."""
import json
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent


def load(name):
    return json.loads((HERE / f"{name}.json").read_text(encoding="utf-8"))


def require(ok, detail):
    if not ok:
        raise ValueError(detail)


def check(name, rounds, size):
    rows = load(name)
    require(len(rows) == rounds, f"{name} expected {rounds} rounds")
    for row in rows:
        require(row["unique"] == row["validated"] == size, f"{name} missing validations")
        require(row["replays"] == size // 5 and row["duplicate_notifications"] == 0,
                f"{name} replay mismatch")
        require(abs(row["decisions_per_s"] * row["elapsed_s"] - size) < 1.5,
                f"{name} reported throughput inconsistent with recorded elapsed time")
        for metric in ("intake", "decision"):
            series = row[metric]
            require(0 < series["p50_ms"] <= series["p95_ms"] <= series["p99_ms"],
                    f"{name} {metric} percentile order invalid")
    return rows


def check_admission(name, count, size):
    rows = check(name, count, size)
    for row in rows:
        require(row["kafka_records"] == size and row["final_lag"] == row["final_outbox"] == 0,
                f"{name} Kafka records or settlement mismatch")
        require(0 <= row["deferred_ids"] <= row["capacity_responses"] and
                row["deferred_ids"] <= size, f"{name} invalid retry counts")
        require(row["decision"]["p95_ms"] <= row["from_batch_start"]["p95_ms"],
                f"{name} invalid timing")
    return rows


def summarize(rows, key):
    for value in sorted(set(r[key] for r in rows)):
        subset = [r for r in rows if r[key] == value]
        require(len(subset) == 3, f"{key} {value} missing repetitions")
        print(key, value, "decisions/s", median(r["decisions_per_s"] for r in subset),
              "p95", median(r["decision"]["p95_ms"] for r in subset),
              "p99", median(r["decision"]["p99_ms"] for r in subset),
              "elapsed", median(r["elapsed_s"] for r in subset),
              "capacity responses", sum(r["capacity_responses"] for r in subset),
              "deferred IDs", sum(r["deferred_ids"] for r in subset))


if __name__ == "__main__":
    for name in ("sequential", "parallel", "batched", "paced"):
        rows = check(name, 3, 5000 if name == "paced" else 1000)
        print(name, "decisions/s", median(r["decisions_per_s"] for r in rows),
              "intake p95", median(r["intake"]["p95_ms"] for r in rows),
              "decision p95", median(r["decision"]["p95_ms"] for r in rows),
              "decision p99", median(r["decision"]["p99_ms"] for r in rows))
    check("stress", 1, 100000)
    for name, windows in [("pressure", [0, 128])]:
        rows = check(name, 2, 100000)
        for row, window in zip(rows, windows):
            require(row.get("max_outstanding", 0) == window, f"{name} wrong credit window")
            for state in (row["before"], row["after"]):
                require(state["lag"] == state["outbox"] == 0 and state["end"] == state["committed"],
                        f"{name} did not settle")
            require(row["after"]["committed"] - row["before"]["committed"] ==
                    row["kafka_records"] == row["validated"], f"{name} Kafka record count mismatch")
            require(max(s["lag"] for s in row["samples"]) == row["max_sampled_lag"],
                    f"{name} lag summary mismatch")
            print(name, "window", window, "decisions/s", row["decisions_per_s"],
                  "decision p95", row["decision"]["p95_ms"], "peak sampled lag", row["max_sampled_lag"])
    expected = {"worker": (1000, 1), "kafka": (500, 1), "db": (500, 1), "risk": (20, 4)}
    observed = {r["outage"]: (r["validated"], r["committed_attempts_per_id"]) for r in load("failures")}
    require(observed == expected, "Outage drills incomplete")
    bursts = check_admission("admission-bursts", 9, 12000)
    require([row["limit"] for row in bursts] == [0, 128, 512, 128, 512, 0, 512, 0, 128],
            "Incorrect admission trial order")
    require(all(r.get("policy", "fixed") == "fixed" and r["clients"] == 24 for r in bursts),
            "Burst sender changed")
    require(all((r["capacity_responses"] > 0) == (r["limit"] > 0) for r in bursts),
            "Capacity responses inconsistent with enabled modes")
    summarize(bursts, "limit")
    outage = check_admission("admission-outage", 1, 1000)[0]
    require(outage["accepted_while_paused"] == outage["persisted_after_restart"] == outage["limit"]
            and outage["deferred_while_paused"] + outage["limit"] == 1000,
            "Admission state changed across restart")
    feedback = check_admission("admission-feedback", 6, 12000)
    require(all(row["limit"] == 128 and row["clients"] == 24 for row in feedback),
            "Feedback experiment changed server capacity or sender count")
    require([r["policy"] for r in feedback] == ["fixed", "aimd", "aimd", "fixed", "fixed", "aimd"],
            "Incorrect feedback trial order")
    summarize(feedback, "policy")
