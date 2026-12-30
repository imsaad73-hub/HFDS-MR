#!/usr/bin/env python3
"""Evaluation of score files (one pair calib.tsv / test.tsv per method and seed; columns: txid label raw prob band).

  per seed  : PR-AUC (average precision), ROC-AUC, F1 and MCC at the threshold that maximises F1 on the CALIBRATION
              split (never tuned on test), Recall@1%FPR, and calibration on the untouched TEST split:
                Brier       = Brier score of the reported probability (column 'prob'; Platt-calibrated if the method has it)
                Brier_raw   = Brier score of the uncalibrated score (column 'raw')
                fraud_rate  = test fraud rate rho;  B_ref = rho*(1-rho) = Brier of the no-skill constant forecast rho
                BSS, BSS_raw = 1 - Brier/B_ref (Brier skill score; > 0 means better than no-skill)
              Throughput is measured separately by the jobs.
  per method: mean, SD and 95% percentile-bootstrap CI of every metric over the R seeds (10,000 resamples).
  per pair  : two-sided Mann-Whitney U test against the reference method (Bonferroni-adjusted), with the rank-biserial
              correlation r_rb (the effect size that matches Mann-Whitney) and Cohen's d (kept for comparison)."""
import argparse, glob, itertools, os, sys
import numpy as np
import pandas as pd
from sklearn.metrics import (average_precision_score, brier_score_loss, f1_score, matthews_corrcoef,
                             precision_recall_curve, roc_auc_score, roc_curve)

METRICS = ["PR_AUC", "ROC_AUC", "F1", "MCC", "Brier", "Brier_raw", "BSS", "BSS_raw", "B_ref", "fraud_rate", "Recall@1%FPR"]
TESTED = ["PR_AUC", "ROC_AUC", "F1", "MCC", "Brier", "Recall@1%FPR"]      # metrics that get significance tests


def load(p):
    d = pd.read_csv(p, sep="\t", header=None, names=["txid", "y", "raw", "prob", "band"])
    return d["y"].to_numpy(), d["prob"].to_numpy(), d["raw"].to_numpy()


def best_f1_threshold(y, s):
    pr, rc, th = precision_recall_curve(y, s)
    f1 = 2 * pr[:-1] * rc[:-1] / np.maximum(pr[:-1] + rc[:-1], 1e-12)
    return float(th[int(np.argmax(f1))]) if len(th) else 0.5


def recall_at_fpr(y, s, fpr_max=0.01):
    fpr, tpr, _ = roc_curve(y, s)
    return float(tpr[fpr <= fpr_max].max())


def seed_metrics(calib, test):
    yc, sc, _ = calib
    y, s, raw = test
    thr = best_f1_threshold(yc, sc)
    pred = (s >= thr).astype(int)
    rho = float(np.mean(y))
    bref = rho * (1 - rho)
    b, braw = brier_score_loss(y, np.clip(s, 0, 1)), brier_score_loss(y, np.clip(raw, 0, 1))
    return {"PR_AUC": average_precision_score(y, s), "ROC_AUC": roc_auc_score(y, s), "F1": f1_score(y, pred, zero_division=0),
            "MCC": matthews_corrcoef(y, pred), "Brier": b, "Brier_raw": braw,
            "BSS": 1 - b / bref if bref > 0 else np.nan, "BSS_raw": 1 - braw / bref if bref > 0 else np.nan,
            "B_ref": bref, "fraud_rate": rho, "n_test": len(y), "Recall@1%FPR": recall_at_fpr(y, s), "threshold": thr}


def boot_ci(x, n=10000, seed=0):
    x = np.asarray(x, float)
    if len(x) < 2:
        return (np.nan, np.nan)
    rng = np.random.default_rng(seed)
    m = x[rng.integers(0, len(x), (n, len(x)))].mean(axis=1)
    return tuple(np.percentile(m, [2.5, 97.5]))


def cohens_d(a, b):
    a, b = np.asarray(a, float), np.asarray(b, float)
    if len(a) < 2 or len(b) < 2:
        return np.nan
    sp = np.sqrt(((len(a) - 1) * a.var(ddof=1) + (len(b) - 1) * b.var(ddof=1)) / (len(a) + len(b) - 2))
    return float((a.mean() - b.mean()) / sp) if sp > 0 else np.nan


def rank_biserial(u, n1, n2):
    """Rank-biserial correlation for Mann-Whitney U (U of the first sample): r = 2U/(n1 n2) - 1, in [-1, 1]."""
    return float(2.0 * u / (n1 * n2) - 1.0) if n1 and n2 else np.nan


def seeds_arg(s):
    out = []
    for part in str(s).split(","):
        if "-" in part:
            a, b = part.split("-"); out += list(range(int(a), int(b) + 1))
        else:
            out.append(int(part))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scores", required=True, help="<root>/<method>/seed<N>/{calib,test}.tsv")
    ap.add_argument("--methods", required=True)
    ap.add_argument("--reference", required=True)
    ap.add_argument("--seeds", default="1")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    methods = a.methods.split(",")
    rows = []
    for m in methods:
        for s in seeds_arg(a.seeds):
            pc, pt = (os.path.join(a.scores, m, "seed%d" % s, f + ".tsv") for f in ("calib", "test"))
            if not (os.path.exists(pc) and os.path.exists(pt)):
                print("missing", m, s, file=sys.stderr); continue
            rows.append({"method": m, "seed": s, **seed_metrics(load(pc), load(pt))})
    per = pd.DataFrame(rows)
    per.to_csv(os.path.join(a.out, "per_seed_metrics.csv"), index=False)
    summ = []
    for m, g in per.groupby("method", sort=False):
        r = {"method": m, "R": len(g)}
        for k in METRICS:
            lo, hi = boot_ci(g[k])
            r.update({k + "_mean": g[k].mean(), k + "_sd": g[k].std(ddof=1) if len(g) > 1 else np.nan, k + "_ci_lo": lo, k + "_ci_hi": hi})
        summ.append(r)
    pd.DataFrame(summ).to_csv(os.path.join(a.out, "summary_metrics.csv"), index=False)
    tests = []
    if a.reference in set(per["method"]):
        from scipy.stats import mannwhitneyu
        ref = per[per.method == a.reference]
        others = [m for m in methods if m != a.reference and m in set(per["method"])]
        for m, k in itertools.product(others, TESTED):
            x, y = ref[k].to_numpy(), per[per.method == m][k].to_numpy()
            if len(x) >= 2 and len(y) >= 2:
                u, p = mannwhitneyu(x, y, alternative="two-sided")
            else:
                u, p = np.nan, np.nan
            tests.append({"reference": a.reference, "method": m, "metric": k, "U": u, "p": p,
                          "r_rb": rank_biserial(u, len(x), len(y)), "d": cohens_d(x, y)})
        t = pd.DataFrame(tests)
        if len(t):
            t["p_bonferroni"] = np.minimum(1.0, t["p"] * t["p"].notna().sum())
            t.to_csv(os.path.join(a.out, "significance_tests.csv"), index=False)
    with open(os.path.join(a.out, "summary_metrics.md"), "w") as f:
        f.write("| method | R | " + " | ".join(TESTED) + " |\n|" + "---|" * (len(TESTED) + 2) + "\n")
        for r in summ:
            f.write("| %s | %d | " % (r["method"], r["R"]) + " | ".join(
                "%.4f [%.4f, %.4f]" % (r[k + "_mean"], r[k + "_ci_lo"], r[k + "_ci_hi"]) for k in TESTED) + " |\n")
        CAL = ["fraud_rate", "B_ref", "Brier_raw", "Brier", "BSS_raw", "BSS"]
        f.write("\n**Calibration on the test split** (Brier_raw = uncalibrated score, Brier = reported probability, "
                "B_ref = rho(1-rho), BSS = 1 - Brier/B_ref)\n\n| method | " + " | ".join(CAL) + " |\n|" + "---|" * (len(CAL) + 1) + "\n")
        for r in summ:
            f.write("| %s | " % r["method"] + " | ".join("%.5f" % r[k + "_mean"] for k in CAL) + " |\n")
    print(open(os.path.join(a.out, "summary_metrics.md")).read())


if __name__ == "__main__":
    main()
