#!/usr/bin/env python3
"""Regression test for Job 4 (distributed SMOTE).
   (1) numeric columns whose values exceed CAT_OFFSET (PaySim balances and amounts often exceed 1,000,000) must be
       INTERPOLATED, not copied as if they were hashed categories;
   (2) hashed categorical columns must be copied from one of the two parents (never a value in between);
   (3) the number of synthetic rows must meet the target minority share."""
import os, subprocess, sys
import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
MR = os.path.join(HERE, "..", "mapreduce")
sys.path.insert(0, MR)
import common  # noqa: E402

rng = np.random.default_rng(3)
rows = []
for i in range(400):
    y = 1 if i < 20 else 0
    big = 2_000_000 + rng.uniform(0, 5e7)                  # numeric, always >= CAT_OFFSET
    small = rng.uniform(0, 500)                              # numeric
    cat = common.hash_cat(rng.choice(["TRANSFER", "CASH_OUT", "PAYMENT"]))
    rows.append(["tx%d" % i, "%d" % (i % 50), str(y), "C%d" % i, "M%d" % i,
                 common.fmt(big), common.fmt(small), common.fmt(cat)])
src = "\n".join("\t".join(r) for r in rows) + "\n"
r = subprocess.run([sys.executable, os.path.join(MR, "job4_smote_mapper.py"), "--ratio", "0.10", "--seed", "1"],
                   input=src, capture_output=True, text=True, cwd=MR)
assert r.returncode == 0, r.stderr
out = [l.split("\t") for l in r.stdout.splitlines()]
syn = [o for o in out if o[0].startswith("syn")]
fr = np.array([[float(x) for x in o[5:]] for o in out if o[2] == "1" and not o[0].startswith("syn")])
S = np.array([[float(x) for x in o[5:]] for o in syn])
N, n_min = len(rows), 20
need = int(np.ceil((0.10 * N - n_min) / 0.9))
assert len(syn) == need, (len(syn), need)
share = (n_min + len(syn)) / (N + len(syn))
assert share >= 0.10 - 1e-9, share
new_big = ~np.isin(S[:, 0], fr[:, 0])
assert new_big.mean() > 0.9, "column >= 1e6 was copied instead of interpolated (%.2f new values)" % new_big.mean()
assert np.isin(S[:, 2], fr[:, 2]).all(), "categorical column was interpolated"
print("SMOTE column handling OK: %d synthetic rows, minority share %.4f, %.0f%% interpolated large-valued entries"
      % (len(syn), share, 100 * new_big.mean()))
