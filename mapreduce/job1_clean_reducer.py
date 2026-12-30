#!/usr/bin/env python3
"""Job 1 (reduce): de-duplicate, join identity to transaction, validate, emit the canonical clean record
   txid  t  label  e1  e2  amount  feature_1 ... feature_d   (all raw strings)."""
import argparse, itertools, sys
import common, schema

ap = argparse.ArgumentParser()
ap.add_argument("--dataset", required=True)
ap.add_argument("--tx-header", required=True)
ap.add_argument("--id-header", default=None)
a = ap.parse_args()
txh = common.read_header(a.tx_header)
idh = common.read_header(a.id_header) if a.id_header else None
sc = schema.get_schema(a.dataset, txh, idh)


def records():
    for line in sys.stdin:
        p = line.rstrip("\n").split("\t")
        yield p[0], p[1], p[2:]


for txid, grp in itertools.groupby(records(), key=lambda x: x[0]):
    tx = idr = None
    n = {"T": 0, "I": 0}
    for _, kind, vals in grp:
        n[kind] += 1
        if kind == "T" and tx is None:
            tx = dict(zip(txh, vals))
        elif kind == "I" and idr is None:
            idr = dict(zip(idh, vals)) if idh else None
    dup = max(n["T"] - 1, 0) + max(n["I"] - 1, 0)      # extra copies of the same record kind
    if dup:
        common.err("reporter:counter:hfds,duplicates_collapsed,%d" % dup)
    if tx is None:                                         # identity row without a transaction
        continue
    if idr:
        tx.update({k: v for k, v in idr.items() if k != "TransactionID"})
    try:
        rec = sc.build(tx)
        label = int(float(rec["label"]))
        amount = float(rec["amount"])
        if label not in (0, 1) or amount < 0:
            raise ValueError
    except (ValueError, KeyError):
        common.err("reporter:counter:hfds,invalid_rows,1")
        continue
    print("\t".join([txid, common.fmt(rec["t"]), str(label), rec["e1"], rec["e2"], common.fmt(amount)]
                    + [str(v) for v in rec["feats"]]))
