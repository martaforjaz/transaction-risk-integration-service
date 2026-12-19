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
