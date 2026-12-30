#!/usr/bin/env python3
"""Summarise the calibration (Platt A, B) and the risk-band distribution of finished runs.
   inspect_calibration.py --work work --dataset paysim --method S5 [--seeds 1-30]"""
import argparse, glob, json, os, collections
import numpy as np

ap = argparse.ArgumentParser()
ap.add_argument("--work", default="work"); ap.add_argument("--dataset", required=True)
ap.add_argument("--method", default="S5"); ap.add_argument("--seeds", default="1")
a = ap.parse_args()
seeds = []
for p in a.seeds.split(","):
    lo, _, hi = p.partition("-"); seeds += list(range(int(lo), int(hi or lo) + 1))
A, B, bands, fr = [], [], collections.Counter(), collections.Counter()
for s in seeds:
    f = os.path.join(a.work, "runs", a.dataset, a.method, "seed%d" % s, "calibrator.json")
    if os.path.exists(f):
        c = json.load(open(f)); A.append(c["A"]); B.append(c["B"])
    t = os.path.join(a.work, "scores", a.dataset, a.method, "seed%d" % s, "test.tsv")
    if os.path.exists(t):
        for l in open(t):
            p = l.rstrip("\n").split("\t"); bands[p[4]] += 1; fr[p[4]] += int(p[1])
if A:
    sA, sB = (np.std(A, ddof=1), np.std(B, ddof=1)) if len(A) > 1 else (0.0, 0.0)
    print("Platt form r = 1/(1+exp(A s + B)):  A = %.4f +- %.4f   B = %.4f +- %.4f   (n=%d seeds; all finite: %s)" %
          (np.mean(A), sA, np.mean(B), sB, len(A), bool(np.isfinite(A + B).all())))
    print("Paper form r = sigma(A* s + B*):     A* = %.4f +- %.4f   B* = %.4f +- %.4f   (A* = -A, B* = -B)" %
          (-np.mean(A), sA, -np.mean(B), sB))
tot = sum(bands.values())
print("band        transactions   share    frauds   fraud-rate")
for b in ("PASS", "ALERT", "CASE", "ESCALATE"):
    n = bands.get(b, 0)
    print("%-10s %12d %7.3f%% %9d %10.4f" % (b, n, 100 * n / max(tot, 1), fr.get(b, 0), fr.get(b, 0) / max(n, 1)))
