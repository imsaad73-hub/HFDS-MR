#!/usr/bin/env python3
"""Job 2 (map-only): type-aware, stateless encoding.
   in : txid t label e1 e2 amount feat...        out: txid t label e1 e2 amount log1p(amount) enc(feat)...
   numbers stay numeric, strings -> CAT_OFFSET + crc32 % 65536, blanks -> -1. No scaling (tree models)."""
import math, sys
import common

for line in sys.stdin:
    p = line.rstrip("\n").split("\t")
    if len(p) < 6:
        continue
    amt = float(p[5])
    out = p[:5] + [common.fmt(amt), common.fmt(math.log1p(amt))]
    out += [common.fmt(common.encode_value(v)) for v in p[6:]]
    print("\t".join(out))
