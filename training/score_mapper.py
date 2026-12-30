#!/usr/bin/env python3
"""Scoring job (map-only). stdin = rows of a split; --model model.json|forest.pkl ; optional --calibrator calibrator.json.
   stdout = txid  label  raw  prob  band       band in PASS / ALERT / CASE / ESCALATE (thresholds tau1<tau2<tau3)."""
import argparse, json, sys
import numpy as np
import gbt_core as C, rf_core

ap = argparse.ArgumentParser()
ap.add_argument("--type", choices=["gbt", "rf"], required=True)
ap.add_argument("--model", required=True)
ap.add_argument("--calibrator", default=None)
ap.add_argument("--tau", default="0.30,0.60,0.85")
a = ap.parse_args()
tau = [float(x) for x in a.tau.split(",")]
if a.type == "gbt":
    model = json.load(open(a.model))
else:
    model = rf_core.loads(open(a.model).read())
cal = json.load(open(a.calibrator)) if a.calibrator else None
BANDS = ["PASS", "ALERT", "CASE", "ESCALATE"]
CH = 200000
buf = []


def flush(buf):
    txid, y, X = C.parse_lines(buf)
    if not len(y):
        return
    raw = C.sigmoid(C.margins_raw(X, model)) if a.type == "gbt" else model.predict_proba1(X)
    prob = C.sigmoid(-(cal["A"] * logit(raw) + cal["B"])) if cal else raw
    band = np.searchsorted(np.asarray(tau), prob, side="right")
    for i in range(len(y)):
        print("%s\t%d\t%.8g\t%.8g\t%s" % (txid[i], y[i], raw[i], prob[i], BANDS[band[i]]))


def logit(p):
    p = np.clip(p, 1e-6, 1 - 1e-6)
    return np.log(p / (1 - p))


for line in sys.stdin:
    buf.append(line)
    if len(buf) >= CH:
        flush(buf); buf = []
flush(buf)
