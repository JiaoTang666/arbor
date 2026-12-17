"""Recompute main table means and sample standard deviations from per-run measurements."""

import csv
import statistics as st
from pathlib import Path


def rows(name):
    with (Path(__file__).resolve().parents[1] / "reference" / name).open(
        encoding="utf-8-sig"
    ) as file:
        return list(csv.DictReader(file))


def main():
    records = rows("baseline_triplicate.csv") + [
        dict(row, method="ArborShard") for row in rows("full_triplicate.csv")
    ]
    groups = ["Monoxide", "CLPA", "SPRING", "SwiftShard-static", "ArborShard"]
    assert len(records) == 15
    print("Method | TPS | mean (s) | P99 (s) | cross (%)")
    for name in groups:
        series = [x for x in records if x["method"] == name]
        assert sorted(int(x["repetition"]) for x in series) == [1, 2, 3]
        values = []
        for k in ["complete_tps", "mean_latency_s", "p99_latency_s", "cross_percent"]:
            v = [float(x[k]) for x in series]
            digits = 3 if k == "cross_percent" else 2
            values.append(f"{st.mean(v):.{digits}f} +/- {st.stdev(v):.{digits}f}")
        print(" | ".join([name] + values))


if __name__ == "__main__":
    main()
