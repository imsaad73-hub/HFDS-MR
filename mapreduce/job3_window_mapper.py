#!/usr/bin/env python3
"""Job 3 (map): sliding-window features, step 1.
   For each entity role (0 = sender/card, 1 = recipient/address) emit
     Q record (a query for this transaction):   role:entity  bucket  0  txid
     A record (bucket aggregate contribution):  role:entity  bucket  1  1  amount  amount^2
   The three leading fields form the composite key; the partitioner uses field 1 only (entity)
   and the comparator sorts by (entity, bucket numeric, kind) -> secondary sort."""
import sys
import common

for line in sys.stdin:
    p = line.rstrip("\n").split("\t")
    if len(p) < 6:
        continue
    txid, t, ents, amt = p[0], p[1], (p[3], p[4]), float(p[5])
    b = common.bucket_of(t)
    for role, e in enumerate(ents):
        if not e:
            continue
        k = "%d:%s" % (role, e)
        print("%s\t%d\t0\t%s" % (k, b, txid))
        print("%s\t%d\t1\t1\t%r\t%r" % (k, b, amt, amt * amt))
