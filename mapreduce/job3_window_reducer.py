#!/usr/bin/env python3
"""Job 3 (reduce): for every Q record of an entity, aggregate the *completed* hourly buckets
   [b-w, b-1] for w in (1, 24, 168) hours. Windows are strictly causal: the transaction's own hour
   (and anything later) is never included, so no future information leaks into a feature.
   Output: txid  role  then for each window: cnt sum avg std vel."""
import sys
from collections import deque
from math import sqrt
import common

W = common.WINDOWS
HORIZON = max(W)


def window_feats(dq, b):
    out = []
    for w in W:
        c = s = ss = 0.0
        for bb, bc, bs, bss in dq:
            if bb >= b - w:
                c += bc; s += bs; ss += bss
        avg = s / c if c else 0.0
        std = sqrt(max(0.0, ss / c - avg * avg)) if c else 0.0
        out += [c, s, avg, std, c / w]
    return out


cur_ent = None
dq = deque()
pend = None            # pending (bucket, cnt, sum, sumsq) accumulator of the newest bucket


def flush_pending():
    global pend
    if pend:
        dq.append(tuple(pend)); pend = None


for line in sys.stdin:
    p = line.rstrip("\n").split("\t")
    ent, b, kind = p[0], int(p[1]), p[2]
    if ent != cur_ent:
        cur_ent, dq, pend = ent, deque(), None
    if pend and pend[0] != b:
        flush_pending()
    while dq and dq[0][0] < b - HORIZON:
        dq.popleft()
    if kind == "0":
        print("\t".join([p[3], ent[0]] + [common.fmt(v) for v in window_feats(dq, b)]))
    else:
        if pend is None:
            pend = [b, 0, 0.0, 0.0]
        pend[1] += int(p[3]); pend[2] += float(p[4]); pend[3] += float(p[5])
