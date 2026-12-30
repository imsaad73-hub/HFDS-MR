#!/usr/bin/env python3
"""SMALL SYNTHETIC files in the IEEE-CIS schema (train_transaction.csv + train_identity.csv) -- smoke test only."""
import argparse, numpy as np
ap = argparse.ArgumentParser(); ap.add_argument("--outdir", required=True); ap.add_argument("--rows", type=int, default=8000)
ap.add_argument("--seed", type=int, default=3); a = ap.parse_args()
rng = np.random.default_rng(a.seed); n = a.rows
dt = np.sort(rng.integers(86400, 86400 * 180, n))
amt = np.round(np.exp(rng.normal(4, 1.2, n)), 2)
prod = rng.choice(list("WCHRS"), n); c4 = rng.choice(["visa", "mastercard", "discover", ""], n)
card1 = rng.integers(1000, 1800, n); addr = rng.integers(100, 400, n).astype(str)
mail = rng.choice(["gmail.com", "yahoo.com", "anonymous.com", ""], n)
v1 = np.where(rng.random(n) < 0.3, "", np.round(rng.normal(0, 1, n), 3).astype(str))
p = 0.01 + 0.08 * (prod == "C") + 0.05 * (mail == "anonymous.com") + 0.04 * (amt > 150)
y = (rng.random(n) < p).astype(int)
h = "TransactionID,isFraud,TransactionDT,TransactionAmt,ProductCD,card1,card4,addr1,P_emaildomain,V1"
rows = [h] + ["%d,%d,%d,%.2f,%s,%d,%s,%s,%s,%s" % (2987000 + i, y[i], dt[i], amt[i], prod[i], card1[i], c4[i], addr[i] if rng.random() > .1 else "", mail[i], v1[i]) for i in range(n)]
open(a.outdir + "/train_transaction.csv", "w").write("\n".join(rows) + "\n")
ids = ["TransactionID,id_01,DeviceType"] + ["%d,%.1f,%s" % (2987000 + i, rng.normal(-5, 3), rng.choice(["mobile", "desktop"])) for i in range(0, n, 4)]
open(a.outdir + "/train_identity.csv", "w").write("\n".join(ids) + "\n")
print("wrote", a.outdir, "rows", n, "fraud", int(y.sum()))
