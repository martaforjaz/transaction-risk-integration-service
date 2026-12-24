"""Verify the saved run summaries and reproduce the comparison table."""
import json
from pathlib import Path
from statistics import median
import sys


def verify(condition, reason):
    if not condition:
        raise ValueError(reason)


def summarize(path):
    data = json.loads(path.read_text(encoding="utf-8"))
    rows = data["runs"]
    policies = ["fixed", "aimd", "latency"]
    size = data["transactions"]
    verify(size == 12000 and len(rows) == 9, "Expected nine complete runs")
    verify((data["clients"], data["lanes_each"], data["offered_per_s"]) == (4, 6, 1500),
           "Unexpected sender configuration")
    verify(data["windows"] == [[2000, 2192], [8000, 8192]], "Unexpected incident schedule")
    for i, r in enumerate(rows):
        verify(r["trial"] == i+1 and r["policy"] == policies[(i//3+i)%3], "Run order")
        verify(r["decisions"] == size and r["replays"] == size//5, "Incomplete workload")
        verify(r["invalid"] == r["missing"] == r["duplicate_commits"] == 0, "Bad outcomes")
        verify(r["risk_errors_retried"] == 128 and len(r["incident_drain_ms"]) == 2, "Faults")
        verify(abs(r["elapsed_s"]*r["decisions_s"] - size) < 1, "Throughput")
        verify(0 <= r["capacity_retried_ids"] <= r["capacity_503"], "Retry counts")
        verify(len(r["client_p99_ms"]) == data["clients"], "Sender counts")
        for key in ("scheduled_to_commit", "scheduled_to_send"):
            t = r[key]
            verify(0 <= t["p50_ms"] <= t["p95_ms"] <= t["p99_ms"], key)
    for metric in ("decisions", "replays", "risk_errors_retried", "missing", "duplicate_commits"):
        print(metric, sum(r[metric] for r in rows))
    print("Policy  decisions/s  p99_ms  total_503  drain1_ms  drain2_ms")
    for policy in policies:
        group = [r for r in rows if r["policy"] == policy]
        print(policy, median(r["decisions_s"] for r in group),
              median(r["scheduled_to_commit"]["p99_ms"] for r in group),
              sum(r["capacity_503"] for r in group),
              *(median(r["incident_drain_ms"][i] for r in group) for i in range(2)))


if __name__ == "__main__":
    summarize(Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).with_name("latency-results.json"))
