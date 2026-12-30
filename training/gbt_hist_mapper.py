#!/usr/bin/env python3
"""Hadoop Streaming mapper for one tree level.
   stdin   = one training partition (records: txid t label e1 e2 | numeric features)
   argv[1] = job.json   (partial tree, level, feature subset, class weights, bin edges, seed)
   argv[2] = model.json (trees finished so far; changes once per tree, shipped via the distributed cache)
   stdout  = "node:feature<TAB>G H count ..." histograms (nbins x 3 numbers)."""
import json, sys
import gbt_core as C

job = json.load(open(sys.argv[1]))
model = json.load(open(sys.argv[2]))
txid, y, X = C.parse_lines(sys.stdin)
if len(y):
    Xb = C.bin_matrix(X, job["edges"])
    F = C.margins_binned(Xb, model)
    h = C.txid_hash(txid)
    for line in C.hist_to_lines(C.partition_histograms(Xb, y, h, F, job["tree"], job)):
        print(line)
