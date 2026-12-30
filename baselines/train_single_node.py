#!/usr/bin/env python3
"""Single-node reference methods (no Hadoop): SN-XGBoost, SN-LightGBM, SN-RF, LR and Isolation Forest (iso), trained on the SAME training
   split and the SAME feature records as Dist-GBT, and written in the same score format so that evaluate.py treats
   all methods identically.  Hyper-parameters follow Table A1 of the paper.
   xgboost / lightgbm are optional imports: a method whose library is missing is skipped with a message.
   Because the records are the exported HFDS-MR feature records (feat_*), 'sn-lightgbm' here IS the paper's
   same-features control SN-LGBM+F. With --platt, a Platt calibrator is fitted on the CALIBRATION split only (same
   procedure as driver.fit_platt) and written to the 'prob' column; 'raw' keeps the uncalibrated score, so
   evaluate.py reports both Brier_raw and Brier."""
import argparse, os, sys
import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "training"))

META = 5


def load(path):
    ids, y, X = [], [], []
    for l in open(path):
        p = l.rstrip("\n").split("\t")
        ids.append(p[0]); y.append(int(p[2])); X.append(p[META:])
    return ids, np.array(y), np.array(X, dtype=np.float32)


def seeds_arg(s):
    out = []
    for part in str(s).split(","):
        if "-" in part:
            a, b = part.split("-"); out += list(range(int(a), int(b) + 1))
        else:
            out.append(int(part))
    return out


def make(name, seed, trees, spw):
    if name == "sn-xgboost":
        import xgboost as xgb
        return xgb.XGBClassifier(n_estimators=trees, max_depth=7, learning_rate=0.05, subsample=0.8, colsample_bytree=0.8,
                                 reg_lambda=1.0, min_child_weight=1, scale_pos_weight=spw, tree_method="hist",
                                 random_state=seed, n_jobs=-1, eval_metric="aucpr")
    if name == "sn-lightgbm":
        import lightgbm as lgb
        return lgb.LGBMClassifier(n_estimators=trees, max_depth=-1, num_leaves=127, learning_rate=0.05, subsample=0.8,
                                  subsample_freq=1, colsample_bytree=0.8, min_child_samples=20, is_unbalance=True,
                                  random_state=seed, n_jobs=-1, verbose=-1)
    if name == "sn-rf":
        from sklearn.ensemble import RandomForestClassifier
        return RandomForestClassifier(n_estimators=trees, max_depth=None, max_features="sqrt", min_samples_leaf=5,
                                      class_weight="balanced", random_state=seed, n_jobs=-1)
    if name == "iso":
        from sklearn.ensemble import IsolationForest
        return IsolationForest(n_estimators=trees, contamination=min(0.5, 1.0 / (1.0 + spw)), random_state=seed, n_jobs=-1)
    if name == "lr":
        from sklearn.linear_model import LogisticRegression
        from sklearn.pipeline import make_pipeline
        from sklearn.preprocessing import StandardScaler
        return make_pipeline(StandardScaler(), LogisticRegression(class_weight="balanced", max_iter=300, C=1.0))
    raise SystemExit("unknown method " + name)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True, help="dir with train0.tsv calib.tsv test.tsv (exported feature records)")
    ap.add_argument("--out", required=True)
    ap.add_argument("--methods", default="sn-xgboost,sn-lightgbm,sn-rf,lr")
    ap.add_argument("--suffix", default="", help="appended to each method name in the output folder, e.g. -platt")
    ap.add_argument("--seeds", default="1")
    ap.add_argument("--trees", type=int, default=500)
    ap.add_argument("--platt", action="store_true", help="Platt-calibrate on the calibration split (prob column)")
    a = ap.parse_args()
    _, ytr, Xtr = load(os.path.join(a.data, "train0.tsv"))
    spw = float((ytr == 0).sum()) / max(1, (ytr == 1).sum())
    splits = {s: load(os.path.join(a.data, s + ".tsv")) for s in ("calib", "test")}
    for m in a.methods.split(","):
        for seed in seeds_arg(a.seeds):
            try:
                clf = make(m, seed, a.trees, spw)
            except ImportError as e:
                print("SKIP %s: %s" % (m, e), file=sys.stderr); break
            if m == "iso":                      # unsupervised: labels unused; anomaly score rescaled to [0, 1] with
                clf.fit(Xtr)                    # min/max of the TRAINING scores (no test information)
                tr = -clf.score_samples(Xtr); lo, hi = float(tr.min()), float(tr.max())
                raw = {s: np.clip((-clf.score_samples(X) - lo) / max(hi - lo, 1e-12), 0, 1) for s, (ids, y, X) in splits.items()}
            else:
                clf.fit(Xtr, ytr)
                raw = {s: clf.predict_proba(X)[:, 1] for s, (ids, y, X) in splits.items()}
            cal = None
            if a.platt:
                import driver
                cal = driver.fit_platt(raw["calib"], splits["calib"][1])
            for s, (ids, y, X) in splits.items():
                r = raw[s]
                p = driver.apply_platt(r, cal) if cal else r
                d = os.path.join(a.out, m + a.suffix, "seed%d" % seed); os.makedirs(d, exist_ok=True)
                if cal:
                    import json; json.dump(cal, open(os.path.join(d, "calibrator.json"), "w"))
                with open(os.path.join(d, s + ".tsv"), "w") as f:
                    for i in range(len(y)):
                        f.write("%s\t%d\t%.8g\t%.8g\t-\n" % (ids[i], y[i], r[i], p[i]))
            print("done", m, "seed", seed)


if __name__ == "__main__":
    main()
