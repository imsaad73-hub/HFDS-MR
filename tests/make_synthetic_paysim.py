#!/usr/bin/env python3
"""Generate a SMALL SYNTHETIC CSV in the PaySim schema -- for smoke-testing the pipeline ONLY.
It is NOT PaySim and results computed on it say nothing about the paper's numbers."""
import argparse, numpy as np

ap = argparse.ArgumentParser()
ap.add_argument("--out", required=True); ap.add_argument("--rows", type=int, default=20000)
ap.add_argument("--seed", type=int, default=7)
a = ap.parse_args()
rng = np.random.default_rng(a.seed)
n = a.rows
types = np.array(["PAYMENT", "TRANSFER", "CASH_OUT", "CASH_IN", "DEBIT"])
p = np.array([0.34, 0.08, 0.35, 0.22, 0.01])
step = np.sort(rng.integers(1, 745, n))
t = rng.choice(types, n, p=p)
amt = np.round(np.exp(rng.normal(5.2, 1.6, n)), 2)
orig = np.array(["C%d" % x for x in rng.integers(0, 3000, n)])
dest = np.array([("M%d" if tt == "PAYMENT" else "C%d") % x for tt, x in zip(t, rng.integers(0, 2500, n))])
bal = np.round(np.exp(rng.normal(8, 1.8, n)), 2)
fraud = np.zeros(n, int)
risky = np.isin(t, ["TRANSFER", "CASH_OUT"])
score = 0.002 + 0.12 * risky * (amt > np.quantile(amt, 0.85))
fraud = (rng.random(n) < score).astype(int)
for i in np.where(fraud == 1)[0]:        # fraud drains the origin account
    amt[i] = np.round(bal[i] * rng.uniform(0.8, 1.0), 2)
newo = np.round(np.maximum(bal - amt, 0), 2)
oldd = np.round(np.exp(rng.normal(7, 2, n)) * (rng.random(n) < 0.6), 2)
newd = np.round(oldd + amt, 2)
rows = ["step,type,amount,nameOrig,oldbalanceOrg,newbalanceOrig,nameDest,oldbalanceDest,newbalanceDest,isFraud,isFlaggedFraud"]
for i in range(n):
    rows.append("%d,%s,%.2f,%s,%.2f,%.2f,%s,%.2f,%.2f,%d,0" % (step[i], t[i], amt[i], orig[i], bal[i], newo[i], dest[i], oldd[i], newd[i], fraud[i]))
for i in rng.integers(1, n, 15):          # a few exact duplicates to exercise de-duplication
    rows.append(rows[i])
open(a.out, "w").write("\n".join(rows) + "\n")
print("wrote", a.out, "rows", len(rows) - 1, "fraud", int(fraud.sum()))
