#!/usr/bin/env python3
"""Temporal split (map-only filter): keep rows with lo <= t < hi (t = hours). Run three times
   (train / calibration / test) so the splits are strictly ordered in time and never overlap."""
import argparse, sys
ap = argparse.ArgumentParser()
ap.add_argument("--lo", type=float, required=True)
ap.add_argument("--hi", type=float, required=True)
a = ap.parse_args()
for line in sys.stdin:
    i = line.find("\t")
    j = line.find("\t", i + 1)
    t = float(line[i + 1:j])
    if a.lo <= t < a.hi:
        sys.stdout.write(line)
