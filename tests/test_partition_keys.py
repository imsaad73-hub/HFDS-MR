#!/usr/bin/env python3
"""Checks (1) the Java Text.hashCode emulation against known values and (2) that the key table of the
partitioning job sends key r to reducer r for several K."""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "mapreduce"))
import common, importlib.util
# Java: "abc".hashCode() with h=0 start is 96354; Hadoop's hashBytes starts at h=1 -> 31**3 + 96354
assert common.jhash("") == 1
assert common.jhash("abc") == 31 ** 3 + 96354, common.jhash("abc")
src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "mapreduce", "repartition_mapper.py")).read()
ns = {}
exec(src[src.index("def key_table"):src.index("keys = key_table")], {"common": common}, ns)
for K in (2, 4, 8, 16, 32, 64):
    keys = ns["key_table"](K)
    assert [common.jpartition(k, K) for k in keys] == list(range(K)), K
print("partition key tables OK for K in 2,4,8,16,32,64")
