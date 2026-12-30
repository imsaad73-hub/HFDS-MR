#!/usr/bin/env python3
"""Sum histograms of identical (node, feature) keys. Also used as the combiner (the operation is associative)."""
import sys
import numpy as np
cur, acc = None, None
for line in sys.stdin:
    k, v = line.rstrip("\n").split("\t")
    a = np.array(v.split(), dtype=np.float64)
    if k != cur:
        if cur is not None:
            print("%s\t%s" % (cur, " ".join("%.12g" % x for x in acc)))
        cur, acc = k, a
    else:
        acc = acc + a
if cur is not None:
    print("%s\t%s" % (cur, " ".join("%.12g" % x for x in acc)))
