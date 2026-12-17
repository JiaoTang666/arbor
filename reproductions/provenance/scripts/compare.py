"""Run after prepare.py. No model fitting. Inputs are read-only."""

import csv
import hashlib
import itertools
import json
import sys
from pathlib import Path

import numpy as np

sys.dont_write_bytecode = True
import evaluate as engine

src = Path(__file__).resolve().parents[1] / "results"
root = src.parents[2] / "runs/provenance"


def read(f):
    return json.loads(f.read_text(encoding="utf-8-sig"))


def write(name, rows):
    with (root / name).open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def cohorts(a):
    # IDs numbered in order of first appearance, as in the prior replay.
    _, ix, inv = np.unique(a[:, 1:].ravel(), return_index=True, return_inverse=True)
    a[:, 1:] = np.argsort(ix).argsort()[inv].reshape(-1, 2)
    return a


def rates(t):
    h = 3600 * np.array([6.0, 48.0, 84.0])
    return (
        np.exp2((t[:, None].astype(float) - 10800) / h) * np.log(2) / h / (1 - np.exp2(-10800 / h))
    )


def score(hist):
    # Only historical rows are visible. For each hour, freeze its pre-hour set.
    t = hist[:, 0]
    assert t.max() < 10800
    n = int(hist[:, 1:].max()) + 1
    born = np.full(n, -1, int)
    dest = np.full(n, -1, int)
    level = np.zeros(n, int)
    counts = np.zeros(n)
    r = rates(t)
    weight = r @ engine.beta
    recent = np.zeros(n)
    one = np.zeros(n)
    raw = np.zeros(n)
    long = np.zeros(n)
    full = np.zeros(n)
    for j, (ts, u, v) in enumerate(hist):
        hour = int(ts) // 3600
        # Both unseen: no historical parent, even if one appears first in the row.
        if born[u] < 0 and born[v] < 0:
            born[u] = born[v] = hour
        elif born[u] < 0 or born[v] < 0:
            child, parent = (u, v) if born[u] < 0 else (v, u)
            born[child] = hour
            if born[parent] < hour:
                counts[parent] += 1
                recent[parent] += weight[j]
                dest[child] = parent
                level[child] = 1
            else:
                dest[child] = dest[parent]
                level[child] = level[parent] + 1
        k = int(born[u] == hour) + int(born[v] == hour)
        if k:
            for x in (u, v):
                if born[x] != hour or dest[x] < 0:
                    continue
                y = dest[x]
                raw[y] += 1 / k
                full[y] += weight[j] / k
                long[y] += r[j, 2] / k
                if level[x] == 1:
                    one[y] += weight[j] / k
    assert np.all(born >= 0) and np.array_equal(counts > 0, full > 0)
    return dict(
        direct=np.bincount(hist[:, 1:].ravel(), minlength=n),
        indicator=(counts > 0).astype(float),
        count=counts,
        decayedCount=recent,
        oneHop=one,
        rawTree=raw,
        longTree=long,
        full=full,
    )


def midrank(x):
    _, i, c = np.unique(x, return_inverse=True, return_counts=True)
    return (np.cumsum(c) - (c - 1) * 0.5)[i]


def corr(x, y):
    x = x - x.mean()
    y = y - y.mean()
    den = (np.sum(x * x) * np.sum(y * y)) ** 0.5
    return float(np.sum(x * y) / den) if den else np.nan


def topweights(x, f):
    k = int(np.ceil(len(x) * f))
    cut = np.partition(x, -k)[-k]
    above = x > cut
    tied = x == cut
    out = above.astype(float) + tied * ((k - above.sum()) / tied.sum())
    assert abs(out.sum() - k) < 1e-7
    return out


def concord(x, y, group):
    # Compare unordered within-group pairs whose fourth-hour outcomes differ.
    # Exact ties on a score get half credit. Exclude equal outcomes from denominator.
    order = np.lexsort((y, group))
    g = group[order]
    a = x[order]
    b = y[order]
    ends = np.r_[0, np.flatnonzero(np.diff(g)) + 1, len(g)]
    hits = 0
    total = 0
    for i, j in zip(ends[:-1], ends[1:]):
        if b[i] == b[j - 1]:
            continue
        k = i
        for z in np.flatnonzero(np.diff(b[i:j])) + i + 1:
            other = np.sort(a[z:j])
            lo = np.searchsorted(other, a[k:z], side="left")
            hi = np.searchsorted(other, a[k:z], side="right")
            hits += (z - k) * (j - z) - 0.5 * (lo + hi).sum()
            total += (z - k) * (j - z)
            k = z
    return float(hits / total) if total else np.nan, total


def evaluate(meta, m, scores, results, groups):
    outcomes = {"sends": m[:, 4], "shares": m[:, 5], "deep": m[:, 7]}
    scores["direct6h"] = m[:, 0]
    pos = scores["count"] > 0
    for pop, mask in [
        ("positive", pos),
        ("all", np.ones(len(pos), bool)),
        ("trimPositive", pos & (m[:, :3].sum(1) <= np.quantile(m[:, :3].sum(1), 0.99))),
    ]:
        n = int(mask.sum())
        y = np.stack([v[mask] for v in outcomes.values()])
        ry = [midrank(v) for v in y]
        # Round rates at 12 decimal places per hour to avoid floating-point tie artifacts.
        for model, s in scores.items():
            x = s[mask]
            if model not in ["indicator", "count", "direct", "rawTree"]:
                x = np.round(x * 3600, 12)
            rx = midrank(x)
            top = [topweights(x, f) for f in [0.01, 0.05, 0.10]]
            for j, k in enumerate(outcomes):
                total = y[j].sum()
                rec = {
                    **meta,
                    "population": pop,
                    "n": n,
                    "target": k,
                    "model": model,
                    "total": total,
                    "active": int((y[j] > 0).sum()),
                    "rho": corr(rx, ry[j]),
                }
                for f, w in zip([1, 5, 10], top):
                    rec["top%d" % f] = float(np.sum(w * y[j]) / total) if total else np.nan
                rec["C"] = rec["conditionalC"] = np.nan
                rec["pairs"] = rec["conditionalPairs"] = 0
                rec["same1"] = rec["same5"] = rec["same10"] = ""
                if pop == "positive":
                    bins = np.floor(np.log(m[mask, :3] * 3600) / np.log(1.25)).astype(int)
                    gi = np.unique(bins, axis=0, return_inverse=True)[1].reshape(-1)
                    rec["C"], rec["pairs"] = concord(x, y[j], np.zeros(n, int))
                    rec["conditionalC"], rec["conditionalPairs"] = concord(x, y[j], gi)
                    for pct, weights in zip([1, 5, 10], top):
                        rec["same" + str(pct)] = int(
                            np.array_equal(
                                topweights(np.round(scores["full"][mask] * 3600, 12), pct / 100),
                                weights,
                            )
                        )
                results.append(rec)
                if pop == "positive" and model in ["full", "count", "decayedCount"]:
                    # Nested tie-aware cutoffs imply equal-mass quintiles, allowing fractional ties.
                    prev = np.zeros(n)
                    for i in range(1, 6):
                        kq = (i * n) / 5
                        cut = np.partition(x, -int(np.ceil(kq)))[-int(np.ceil(kq))]
                        w = (x > cut).astype(float) + (x == cut) * (
                            (kq - (x > cut).sum()) / (x == cut).sum()
                        )
                        rec2 = {
                            **meta,
                            "model": model,
                            "target": k,
                            "quintile_high_to_low": i,
                            "mean": float(np.sum((w - prev) * y[j]) / (n / 5)),
                        }
                        groups.append(rec2)
                        prev = w


def summary(results):
    out = []
    draws = np.array(list(itertools.product(range(6), repeat=6)))
    for pop, target in itertools.product(
        ["positive", "all", "trimPositive"], ["sends", "shares", "deep"]
    ):
        rows = [r for r in results if r["population"] == pop and r["target"] == target]
        for metric in ["rho", "top1", "top5", "top10", "C", "conditionalC"]:
            models = {}
            for r in rows:
                models.setdefault(r["model"], []).append(r[metric])
            for name, v in models.items():
                v = np.array(v)
                delta = np.array(models["full"]) - v
                ok = np.isfinite(delta)
                if not ok.any():
                    continue
                block = delta.reshape(6, 4)
                good = np.isfinite(block).any(1)
                bm = np.array([np.nanmean(b) for b in block[good]])
                ci = np.quantile(bm[draws].mean(1), [0.025, 0.975]) if good.all() else [np.nan] * 2
                out.append(
                    dict(
                        population=pop,
                        target=target,
                        metric=metric,
                        baseline=name,
                        baseline_mean=v[ok].mean(),
                        full_mean=np.array(models["full"])[ok].mean(),
                        mean_delta=delta[ok].mean(),
                        median_delta=np.median(delta[ok]),
                        wins=int((delta > 1e-12).sum()),
                        ties=int((abs(delta) <= 1e-12).sum()),
                        losses=int((delta < -1e-12).sum()),
                        valid=int(ok.sum()),
                        trace_wins=int((bm > 1e-12).sum()),
                        trace_ties=int((abs(bm) <= 1e-12).sum()),
                        trace_count=len(bm),
                        low=ci[0],
                        high=ci[1],
                    )
                )
    return out


def run():
    # Validate pair counting and fractional selection against brute force.
    rng = np.random.default_rng(891)
    for _ in range(20):
        x, y, h = rng.integers(0, 5, size=(3, 50))
        pairs = [
            0.5 + 0.5 * np.sign((x[i] - x[j]) * (y[i] - y[j]))
            for i, j in itertools.combinations(range(len(x)), 2)
            if h[i] == h[j] and y[i] != y[j]
        ]
        answer, n = concord(x, y, h)
        assert n == len(pairs) and answer == np.mean(pairs)
        assert np.array_equal(midrank(x), [1 + (x < u).sum() + ((x == u).sum() - 1) / 2 for u in x])
    if not (root / "inputs.npz").exists():
        raise FileNotFoundError("Run prepare.py with the XBlock directory first")
    records = sorted(read(src / "hourly.json"), key=lambda r: (r["block"], r["offset"]))
    data = np.load(root / "inputs.npz")
    results = []
    groups = []
    assert len(records) == 24 and len(set(r["block"] for r in records)) == 6
    for block, rs in itertools.groupby(records, key=lambda z: z["block"]):
        a = data[str(block)]
        rs = list(rs)
        assert [r["offset"] for r in rs] == [0, 4, 8, 12]
        for r in rs:
            start = r["offset"] * 3600
            z = a[(a[:, 0] >= start) & (a[:, 0] < start + 14400)].copy()
            z[:, 0] -= start
            z = cohorts(z)
            assert hashlib.sha256(z.tobytes()).hexdigest() == r["inputDigest"]
            scores = score(z[z[:, 0] < 10800])
            m, stats = engine.compute(z, 1, 3)
            assert all(r[k] == v for k, v in stats.items())
            assert np.allclose(m[:, 3], scores["full"], rtol=1e-12, atol=1e-17)
            assert np.array_equal(m[:, 3] > 0, scores["indicator"] > 0)
            assert (scores["indicator"] > 0).sum() == r["main"]["positive"]
            meta = {k: r[k] for k in ("block", "offset", "startUTC")}
            evaluate(meta, m, scores, results, groups)
        print(block, "OK", flush=True)
    write("windows.csv", results)
    write("quintiles.csv", groups)
    write("summary.csv", summary(results))
    import math

    for name in ("windows.csv", "summary.csv", "quintiles.csv"):
        with (
            (root / name).open(encoding="utf-8-sig") as actual,
            (src / name).open(encoding="utf-8-sig") as expected,
        ):
            for row, ref in zip(csv.reader(actual), csv.reader(expected), strict=True):
                for x, y in zip(row, ref, strict=True):
                    if x != y:
                        assert math.isclose(float(x), float(y), rel_tol=1e-10, abs_tol=1e-12), (
                            name,
                            x,
                            y,
                        )
        print(name, "verified")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run without -O")
    run()
