#!/usr/bin/env python3
"""Dist-RF (map-only): each mapper trains one sub-forest on its own partition. The forest of B trees is spread
   over K partitions: trees(p) = B // K + (1 if p < B % K).  Output: one line "SUBFOREST<TAB>partition<TAB>base64 pickle"."""
import argparse, sys
import numpy as np
from sklearn.ensemble import RandomForestClassifier
import os
sys.path.insert(0, ".")
import gbt_core as C, rf_core

ap = argparse.ArgumentParser()
ap.add_argument("--trees", type=int, default=500)
ap.add_argument("--partitions", type=int, default=32)
ap.add_argument("--seed", type=int, default=1)
ap.add_argument("--class-weight", choices=["balanced", "none"], default="balanced")
ap.add_argument("--min-leaf", type=int, default=5)
a = ap.parse_args()
part = int(os.environ.get("mapreduce_task_partition", "0"))
n = a.trees // a.partitions + (1 if part < a.trees % a.partitions else 0)
txid, y, X = C.parse_lines(sys.stdin)
if n > 0 and len(y) > 1 and len(set(y.tolist())) == 2:
    rf = RandomForestClassifier(n_estimators=n, max_depth=None, max_features="sqrt", min_samples_leaf=a.min_leaf,
                                class_weight=None if a.class_weight == "none" else "balanced",
                                random_state=a.seed * 1000 + part, n_jobs=1)
    rf.fit(X.astype(np.float32), y)
    print("SUBFOREST\t%d\t%s" % (part, rf_core.dumps(rf)))
elif n > 0:      # partition without both classes: its share of trees is lost -> make that visible
    sys.stderr.write("reporter:counter:hfds,rf_partitions_skipped_one_class,1\n")
    sys.stderr.write("reporter:counter:hfds,rf_trees_lost,%d\n" % n)
