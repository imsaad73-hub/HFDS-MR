#!/usr/bin/env python3
"""Independent (pandas, brute-force) re-computation of the causal window features of Job 3
and comparison with the MapReduce output.  Usage: test_window_causality.py <work>/hdfs/hfds/stage/<ds>/feat"""
import glob, sys, math
import numpy as np, pandas as pd

d = sys.argv[1]
rows = []
for f in sorted(glob.glob(d + "/part-*")):
    for l in open(f):
        rows.append(l.rstrip("\n").split("\t"))
df = pd.DataFrame(rows)
nf = df.shape[1]
df["t"] = df[1].astype(float); df["amt"] = df[5].astype(float)
df["b"] = np.floor(df["t"]).astype(int)           # hourly buckets (PaySim step = 1 h)
W = (1, 24, 168)
bad = n = 0
for role, ecol in ((0, 3), (1, 4)):
    base = nf - 30 + 15 * role
    g = {k: v for k, v in df.groupby(ecol)}
    for ent, sub in list(g.items())[:300]:
        for i, r in sub.sample(min(len(sub), 6), random_state=1).iterrows():
            for wi, w in enumerate(W):
                m = sub[(sub["b"] >= r["b"] - w) & (sub["b"] <= r["b"] - 1)]
                c, s = len(m), m["amt"].sum()
                exp = [c, s, s / c if c else 0.0, m["amt"].std(ddof=0) if c else 0.0, c / w]
                got = [float(r[base + 5 * wi + j]) for j in range(5)]
                n += 1
                if not np.allclose(exp, got, rtol=1e-3, atol=1e-2):
                    bad += 1
                    if bad < 5: print("MISMATCH", ent, r["b"], w, exp, got)
print("checked %d (entity, tx, window) triples; mismatches: %d" % (n, bad))
sys.exit(1 if bad else 0)
