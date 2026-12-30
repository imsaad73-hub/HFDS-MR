#!/usr/bin/env python3
"""Job 3b (reduce): append the role-0 and role-1 window features (zeros when the entity is missing)."""
import itertools, sys
import common

Z = [common.fmt(0)] * common.WIN_PER_ROLE
for txid, grp in itertools.groupby((l.rstrip("\n").split("\t") for l in sys.stdin), key=lambda x: x[0]):
    enc, f = None, {"F0": Z, "F1": Z}
    for p in grp:
        if p[1] == "E":
            enc = p[2:]
        else:
            f[p[1]] = p[2:]
    if enc is not None:
        print("\t".join([txid] + enc + f["F0"] + f["F1"]))
