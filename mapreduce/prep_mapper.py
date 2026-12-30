#!/usr/bin/env python3
"""Training-prep job (map): class counts and a deterministic hash sample for quantile bin edges.
   emits  C <label> <count>   and   S <numeric features...>"""
import argparse, sys
import common
ap = argparse.ArgumentParser()
ap.add_argument("--sample-pct", type=int, default=2)
a = ap.parse_args()
c = {"0": 0, "1": 0}
for line in sys.stdin:
    p = line.rstrip("\n").split("\t")
    c[p[2]] = c.get(p[2], 0) + 1
    if common.crc(p[0]) % 100 < a.sample_pct:
        print("S\t" + "\t".join(p[common.META_COLS:]))
for k, v in c.items():
    print("C\t%s\t%d" % (k, v))
