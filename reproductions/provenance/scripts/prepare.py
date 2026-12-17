"""Run with no argument for local verification. Pass an XBlock ZIP directory to rebuild the anonymized inputs."""

import hashlib
import json
import sys
from pathlib import Path

import numpy as np
from evaluate import base, beta, compare, compute, prepare, verify

results = base.parent / "results"
output = base.parents[2] / "runs/provenance"
output.mkdir(exist_ok=True, parents=True)


def load(p):
    return json.loads((results / p).read_text(encoding="utf-8-sig"))


hours = load("hourly.json")
days = load("daily.json")


def rebuild(folder):
    parts = {}
    for b in sorted(set(r["block"] for r in hours)):
        src = folder / f"{b}to{b + 249999}_BlockTransaction.zip"
        if not src.exists():
            raise FileNotFoundError(src)
        d = 72 if b == 20000000 else 96 if b == 20250000 else 16
        raw, meta = prepare(src, b, 1, 0, d - 1)
        assert meta["sha256ThroughBoundary"] == next(
            x["sha256ThroughBoundary"]
            for x in hours + days
            if x["block"] == b and x["offset"] + (1 + x["history"]) * x["hours"] == d
        )
        parts[str(b)] = raw
    np.savez_compressed(output / "inputs.npz", **parts)


def check(x, y):
    if isinstance(y, dict):
        assert x.keys() == y.keys()
        for k in y:
            check(x[k], y[k])
    else:
        np.testing.assert_allclose(x, y, rtol=1e-10, atol=1e-12)


def replay():
    if not (output / "inputs.npz").exists():
        raise FileNotFoundError("Supply the XBlock archive directory to prepare.py first")
    with np.load(output / "inputs.npz") as ar:
        for r in hours + days:
            t = ar[str(r["block"])]
            start = r["offset"] * 3600
            end = start + r["hours"] * 3600 * (1 + r["history"])
            data = t[(t[:, 0] >= start) & (t[:, 0] < end)]
            if start:
                data[:, 0] -= start
                _, ix, inv = np.unique(
                    data[:, 1:].reshape(-1), return_index=True, return_inverse=True
                )
                data[:, 1:] = np.argsort(ix).argsort()[inv].reshape(-1, 2)
            assert hashlib.sha256(data.tobytes()).hexdigest() == r["inputDigest"]
            m, meta = compute(data, r["hours"], r["history"])
            assert all(r[k] == v for k, v in meta.items())
            rate = m[:, :3].sum(1)
            for key, result in [
                ("main", compare(m)),
                ("age", compare(m, True)),
                ("trim", compare(m[rate <= np.quantile(rate, 0.99)])),
            ]:
                check(result, r[key])
            if r["hours"] == 1:
                old, stats = verify.infer([tuple(map(int, row)) for row in data], beta)
                assert stats == meta and np.allclose(old, m[:, :6], rtol=1e-11, atol=1e-16)
            print(r["startUTC"], r["hours"], r["history"], "OK", flush=True)
            del m, rate, data, t


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run without -O")
    if len(sys.argv) > 1:
        rebuild(Path(sys.argv[1]))
    replay()
