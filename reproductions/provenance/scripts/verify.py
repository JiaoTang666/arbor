"""Reference implementation for hourly windows. Python 3.11+, NumPy."""

import struct
import zlib
from collections import defaultdict

import numpy as np


def lines(f):
    if f.read(4) != b"PK\x03\x04":
        f.seek(0)
        yield from f
        return
    header = f.read(26)
    assert struct.unpack_from("<H", header, 4)[0] == 8
    f.read(sum(struct.unpack_from("<HH", header, 22)))
    z = zlib.decompressobj(-15)
    buf = b""
    while data := f.read(131072):
        rows = (buf + z.decompress(data)).split(b"\n")
        buf = rows.pop()
        for row in rows:
            yield row + b"\n"
        if z.eof:
            break


def infer(rows, beta):
    first = {}
    parent = {}
    anchor = {}
    direct = defaultdict(lambda: np.zeros(3))
    e = defaultdict(float)
    send = defaultdict(int)
    credit = defaultdict(float)
    h = np.array([6, 48, 84]) * 3600
    norm = np.log(2) / h / (1 - np.exp2(-10800 / h))
    unseen = 0
    allshares = 0
    allout = 0
    counts = [0] * 4
    for j, (t, u, v) in enumerate(rows):
        b = t // 3600
        counts[b] += 1
        for a, o in ((u, v), (v, u)):
            if a not in first:
                first[a] = (j, b)
                parent[a] = o if o in first and first[o][0] < j else None
                anchor[a] = None if parent[a] is None else (o if first[o][1] < b else anchor[o])
        new = [a for a in (u, v) if first[a][1] == b]
        if b < 3:
            w = norm * np.exp2(-(10800 - t) / h)
            direct[u] += w
            direct[v] += w
            for a in new:
                if anchor[a] is not None:
                    e[anchor[a]] += float(w @ beta) / len(new)
        else:
            if first[u][1] == 3 and first[u][0] < j:
                allout += 1
                if anchor[u] is not None:
                    send[anchor[u]] += 1
            if new:
                allshares += 1
            for a in new:
                if anchor[a] is not None:
                    credit[anchor[a]] += 1 / len(new)
                else:
                    unseen += 1 / len(new)
    assert sum(credit.values()) + unseen == allshares
    return np.array([[*direct[a], e[a], send[a], credit[a]] for a in direct]), dict(
        counts=counts,
        accounts=len(direct),
        resolvedOut=sum(send.values()),
        allOut=allout,
        attributed=sum(credit.values()),
        unresolved=unseen,
    )
