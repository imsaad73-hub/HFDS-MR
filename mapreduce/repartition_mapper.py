#!/usr/bin/env python3
"""Partitioning job (map). Assigns each training row to one of K partitions through its *shuffle key*.
   The key table is built so that Java's default HashPartitioner (Text.hashCode() mod K) sends key k_r
   exactly to reducer r. This makes the layout deterministic without writing a Java class.
   mode=stratified : fraud rows are dealt round-robin over the K partitions (every partition receives
                     the same number of frauds +-1 per mapper); legitimate rows are co-located by
                     hash of the sender/card entity (entity-aligned).
   mode=random     : every row is routed by hash(txid) (the S0/S1 ablation baseline)."""
import argparse, sys
import common

ap = argparse.ArgumentParser()
ap.add_argument("--mode", choices=["stratified", "random"], default="stratified")
ap.add_argument("--partitions", type=int, default=32)
a = ap.parse_args()
K = a.partitions


def key_table(k):
    tab, i = {}, 0
    while len(tab) < k:
        s = "p%d" % i
        tab.setdefault(common.jpartition(s, k), s)
        i += 1
    return [tab[r] for r in range(k)]


keys = key_table(K)
n_fraud = 0
offset = (common.crc(common.input_file()) + common.task_partition()) % K
for line in sys.stdin:
    p = line.split("\t", 5)
    if len(p) < 6:
        continue
    if a.mode == "stratified":
        if p[2] == "1":
            r = (offset + n_fraud) % K
            n_fraud += 1
        else:
            r = common.crc(p[3] or p[0]) % K
    else:
        r = common.crc(p[0]) % K
    sys.stdout.write(keys[r] + "\t" + line)
