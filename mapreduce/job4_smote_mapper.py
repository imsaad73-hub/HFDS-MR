#!/usr/bin/env python3
"""Job 4 (map-only): distributed SMOTE. One mapper = one HDFS partition (split.minsize is set so a file is
   never divided), therefore synthetic samples are interpolated only between fraud rows of the SAME
   partition (no cross-partition leakage). Applied to the training split only.
   Target: minority share p = (n_min + s) / (N + s)  ->  s = (p*N - n_min) / (1 - p)."""
import argparse, sys
import numpy as np
import common

ap = argparse.ArgumentParser()
ap.add_argument("--ratio", type=float, default=0.10)
ap.add_argument("--k", type=int, default=5)
ap.add_argument("--seed", type=int, default=1)
a = ap.parse_args()

rows = [l.rstrip("\n").split("\t") for l in sys.stdin if l.strip()]
for r in rows:
    print("\t".join(r))
N = len(rows)
minority = [r for r in rows if r[2] == "1"]
n_min = len(minority)
s = int(max(0, np.ceil((a.ratio * N - n_min) / (1 - a.ratio))))
common.err("reporter:counter:hfds,smote_synthetic,%d" % s)
if n_min < 2 or s == 0:
    sys.exit(0)

from sklearn.neighbors import NearestNeighbors
X = np.array([r[common.META_COLS:] for r in minority], dtype=float)
# Hashed categorical columns (copy, never interpolate). A column is categorical only if EVERY non-missing value in the
# whole partition is an integer inside the hash range [CAT_OFFSET, CAT_OFFSET + HASH_SPACE). The earlier test
# "any value >= CAT_OFFSET" also caught ordinary numeric columns (PaySim balances and amounts often exceed 1,000,000),
# which were then copied instead of interpolated.
XA = np.array([r[common.META_COLS:] for r in rows], dtype=float)
obs = XA != common.MISSING
in_rng = (XA >= common.CAT_OFFSET) & (XA < common.CAT_OFFSET + common.HASH_SPACE) & (XA == np.floor(XA))
cat = (in_rng | ~obs).all(axis=0) & obs.any(axis=0)
del XA, obs, in_rng
sd = X.std(axis=0)
sd[sd == 0] = 1.0
k = min(a.k, n_min - 1)
nn = NearestNeighbors(n_neighbors=k + 1).fit(X / sd)
idx = nn.kneighbors(X / sd, return_distance=False)           # column 0 is the point itself
rng = np.random.default_rng(a.seed * 1000 + common.task_partition())
base = rng.integers(0, n_min, s)
nb = idx[base, rng.integers(1, k + 1, s)]
lam = rng.random(s)[:, None]
S = X[base] + lam * (X[nb] - X[base])
S[:, cat] = np.where(lam < 0.5, X[base][:, cat], X[nb][:, cat])
for i in range(s):
    m = minority[base[i]]
    meta = ["syn%d_%d_%d" % (a.seed, common.task_partition(), i), m[1], "1", m[3], m[4]]
    print("\t".join(meta + [common.fmt(v) for v in S[i]]))
