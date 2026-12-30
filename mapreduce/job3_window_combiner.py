#!/usr/bin/env python3
"""Job 3 (combine): merge consecutive A records of the same (entity, bucket); Q records pass through.
   Input is already sorted by (entity, bucket, kind), so merging is a single streaming pass.
   This cuts shuffle volume from one A record per transaction to one per entity-hour."""
import sys

cur, cnt, s, ss = None, 0, 0.0, 0.0


def flush():
    if cur is not None:
        print("%s\t%s\t1\t%d\t%r\t%r" % (cur[0], cur[1], cnt, s, ss))


for line in sys.stdin:
    p = line.rstrip("\n").split("\t")
    if p[2] == "1":
        key = (p[0], p[1])
        if key != cur:
            flush()
            cur, cnt, s, ss = key, 0, 0.0, 0.0
        cnt += int(p[3]); s += float(p[4]); ss += float(p[5])
    else:
        flush(); cur = None
        print(line.rstrip("\n"))
flush()
