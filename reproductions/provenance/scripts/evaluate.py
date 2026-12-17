"""Filter XBlock transfers and compute matched activity statistics."""

import datetime
import gzip
import hashlib
import json
import struct
from pathlib import Path

import numpy as np

base = Path(__file__).resolve().parent

import verify

beta = np.array(json.loads((base.parents[2] / "models/fusion.json").read_text())["entry_weights"])


def prepare(src, block, h, offset, history):
    start = None
    raw = 0
    sha = hashlib.sha256()
    last = 0
    ids = {}
    records = bytearray()
    with (gzip.open if str(src).endswith(".gz") else open)(src, "rb") as f:
        for j, row in enumerate(verify.lines(f)):
            sha.update(row)
            if j == 0:
                assert row.startswith(b"blockNumber,timestamp")
                continue
            c = row.split(b",")
            t = int(c[1])
            if start is None:
                start = t + offset * 3600
                assert int(c[0]) == block
            assert t >= last
            last = t
            if t < start:
                continue
            if t >= start + h * 3600 * (history + 1):
                break
            raw += 1
            if (
                c[6:8] != [b"0", b"0"]
                or not len(c[3]) == len(c[4]) == 42
                or c[3] == c[4]
                or int(c[8]) < 0
            ):
                continue
            x, y = (ids.setdefault(c[i], len(ids)) for i in (3, 4))
            records.extend(struct.pack("<III", t - start, x, y))
        else:
            raise ValueError("archive too short")
    return np.frombuffer(records, dtype="<u4").reshape(-1, 3), dict(
        history=history,
        block=block,
        offset=offset,
        hours=h,
        startUTC=datetime.datetime.fromtimestamp(start, datetime.timezone.utc).isoformat(),
        raw=raw,
        firstExcludedBlock=int(c[0]),
        sha256ThroughBoundary=sha.hexdigest(),
        inputDigest=hashlib.sha256(records).hexdigest(),
    )


def compute(data, h, history):
    w = h * 3600
    cut = w * history
    t = data[:, 0]
    uv = data[:, 1:].reshape(-1)
    first = np.full(int(uv.max()) + 1, len(t), dtype=np.int32)
    np.minimum.at(first, uv, np.arange(len(uv), dtype=np.int32) // 2)
    born = t[first] // w
    n = int((born < history).sum())
    assert (born[:n] < history).all()
    parent = np.where(
        data[first, 1] == np.arange(len(first)), data[first, 2], data[first, 1]
    ).astype(np.int32)
    parent[first[parent] >= first] = -1
    # A pointer moves to its parent's anchor only for within-window links.
    anchor = np.full(len(first) + 1, -1, dtype=np.int32)
    depth = np.zeros_like(anchor)
    for i, p in enumerate(parent):
        if p >= 0:
            anchor[i] = p if born[p] < born[i] else anchor[p]
            depth[i] = 1 if born[p] < born[i] else depth[p] + 1
    u = int(np.searchsorted(t, cut))
    a = uv[: 2 * u]
    direct = np.empty((n, 3))
    rates = np.zeros(u)
    for k, hh in enumerate([6, 48, 84]):
        half = hh * 3600
        v = (
            np.exp2((t[:u].astype(float) - cut) / half)
            * np.log(2)
            / half
            / (1 - 2 ** (-cut / half))
        )
        direct[:, k] = np.bincount(a, weights=np.repeat(v, 2), minlength=n)
        rates += v * beta[k]

    def shares(x, b, weight):
        new = born[x].reshape(-1, 2) == b[:, None]
        loc = np.flatnonzero(new.ravel())
        idx = x[loc]
        j = loc // 2
        val = weight[j] / new.sum(1)[j]
        valid = anchor[idx] >= 0
        return (
            np.bincount(anchor[idx[valid]], val[valid], minlength=n),
            float(val[~valid].sum()),
            int(new.any(1).sum()),
        )

    demand, _, _ = shares(a, t[:u] // w, rates)
    credit, lost, total = shares(uv[2 * u :], t[u:] // w, np.ones(len(t) - u))
    assert credit.sum() + lost == total
    send = data[u:, 1]
    send = send[(born[send] == history) & (first[send] < np.arange(u, len(t)))]
    good = send[anchor[send] >= 0]
    out = np.bincount(anchor[good], minlength=n)
    deep = np.bincount(anchor[good[depth[good] > 1]], minlength=n)
    return np.column_stack((direct, demand, out, credit, born[:n], deep)), dict(
        counts=np.bincount(t // w).tolist(),
        accounts=n,
        allOut=len(send),
        resolvedOut=len(good),
        attributed=float(credit.sum()),
        unresolved=lost,
    )


def compare(m, age=False):
    code = np.zeros(len(m), dtype=np.int64)
    for k in range(3):
        z = np.floor(np.log(m[:, k] * 3600) / np.log(1.25)).astype(int)
        assert abs(z).max() < 500
        code = code * 1024 + z + 500
    if age:
        code = code * 4 + m[:, 6].astype(int)
    _, idx = np.unique(code, return_inverse=True)
    pos = m[:, 3] > 0
    count = lambda y: np.bincount(idx, y)
    a = count(pos)
    b = count(~pos)
    ok = (a > 0) & (b > 0)
    A = a[ok]
    B = b[ok]
    res = dict(
        positive=int(pos.sum()),
        matchedPositive=int(A.sum()),
        matchedZero=int(B.sum()),
        strata=len(A),
    )
    assert len(A) > 1
    for col, key in [(4, "outbound"), (5, "shares"), (7, "multiHopSends")]:
        y = m[:, col]
        p = count(y * pos)[ok]
        q = count(y * (~pos))[ok] * A / B
        rng = np.random.default_rng(20261216)
        delta = p - q
        boot = []
        for i in range(50):
            ids = rng.integers(len(A), size=(40, len(A)))
            boot.extend(delta[ids].sum(1) / A[ids].sum(1))
        res[key] = dict(
            positiveMean=p.sum() / A.sum(),
            zeroMean=q.sum() / A.sum(),
            difference=delta.sum() / A.sum(),
            ci=np.quantile(boot, [0.025, 0.975]).tolist(),
            positiveActive=count((y > 0) & pos)[ok].sum() / A.sum(),
            zeroActive=(count((y > 0) & (~pos))[ok] * A / B).sum() / A.sum(),
        )
    return res
