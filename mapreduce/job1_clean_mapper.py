#!/usr/bin/env python3
"""Job 1 (map): parse CSV rows and key them by transaction id.
   PaySim: id = hash of the whole row (exact duplicates collapse in the reducer).
   IEEE-CIS: id = TransactionID; rows from the identity table are tagged 'I' (reduce-side join)."""
import argparse, csv, sys
import common, schema

ap = argparse.ArgumentParser()
ap.add_argument("--dataset", required=True)
ap.add_argument("--tx-header", required=True)
ap.add_argument("--id-header", default=None)
a = ap.parse_args()
txh = common.read_header(a.tx_header)
idh = common.read_header(a.id_header) if a.id_header else None
sc = schema.get_schema(a.dataset, txh, idh)
is_id = "identity" in common.input_file().lower()
header = idh if is_id else txh


def clean(v):
    return v.replace("\t", " ").replace("\r", " ").replace("\n", " ")


for line in sys.stdin:
    line = line.rstrip("\n")
    if not line.strip():
        continue
    row = next(csv.reader([line]))
    if row[0] == header[0] or len(row) != len(header):      # header line or malformed row
        common.err("reporter:counter:hfds,skipped_rows,1")
        continue
    if is_id:
        print("\t".join([clean(row[0]), "I"] + [clean(v) for v in row]))
    else:
        print("\t".join([sc.txid(line, row), "T"] + [clean(v) for v in row]))
