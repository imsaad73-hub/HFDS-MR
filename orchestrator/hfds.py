#!/usr/bin/env python3
"""HFDS-MR orchestrator: runs the whole pipeline of the paper as a chain of Hadoop Streaming jobs.

  python3 hfds.py --backend local  ...   # emulated on one machine (smoke test / development)
  python3 hfds.py --backend hadoop ...   # real cluster: hadoop-streaming jobs + HDFS

Stages (sub-commands):  ingest -> features -> split -> run (train + calibrate + score) -> baselines -> evaluate
Logical paths are identical on both back-ends:  /hfds/raw/<ds>   /hfds/stage/<ds>/...   /hfds/scores/<ds>/<method>/seed<N>/..."""
import argparse, json, os, subprocess, sys, time
import numpy as np

ROOT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
MR, TR, EV, BL = (os.path.join(ROOT, d) for d in ("mapreduce", "training", "evaluation", "baselines"))
sys.path[:0] = [os.path.join(ROOT, "orchestrator"), TR, MR, EV]
from backends import LocalBackend, HadoopBackend      # noqa: E402
import driver                                          # noqa: E402
import gbt_core as C                                   # noqa: E402
import rf_core                                         # noqa: E402

PY = "python3"
COMMON = [os.path.join(MR, "common.py")]
VARIANTS = {   # ablation ladder  S0 .. S5  (each step adds one component)
    "S0": dict(windows=0, partitioner="random", smote=0, cost=0, platt=0),
    "S1": dict(windows=1, partitioner="random", smote=0, cost=0, platt=0),
    "S2": dict(windows=1, partitioner="stratified", smote=0, cost=0, platt=0),
    "S3": dict(windows=1, partitioner="stratified", smote=1, cost=0, platt=0),
    "S4": dict(windows=1, partitioner="stratified", smote=1, cost=1, platt=0),
    "S5": dict(windows=1, partitioner="stratified", smote=1, cost=1, platt=1),
}


def mp(*names): return [os.path.join(MR, n) for n in names]


def seeds_arg(s):
    out = []
    for part in str(s).split(","):
        if "-" in part:
            a, b = part.split("-"); out += list(range(int(a), int(b) + 1))
        else:
            out.append(int(part))
    return out


class Ctx:
    def __init__(self, a):
        self.a = a
        self.work = os.path.abspath(a.work); os.makedirs(self.work, exist_ok=True)
        self.b = LocalBackend(os.path.join(self.work, "hdfs")) if a.backend == "local" else HadoopBackend()
        self.K = a.partitions
        self.R = a.reduces

    def stage(self, ds, *p): return "/".join(["/hfds/stage", ds] + list(p))
    def raw(self, ds, *p): return "/".join(["/hfds/raw", ds] + list(p))
    def local(self, *p):
        d = os.path.join(self.work, *p); os.makedirs(os.path.dirname(d), exist_ok=True); return d


# ============================================================================== stage: ingest
def cmd_ingest(c, a):
    c.b.mkdir(c.raw(a.dataset))
    if a.dataset == "paysim":
        c.b.put(a.file, c.raw("paysim", "paysim.csv"))
    else:
        c.b.put(a.file, c.raw("ieee", "train_transaction.csv"))
        c.b.put(a.identity, c.raw("ieee", "train_identity.csv"))
    print("ingested", a.dataset)


def header_files(c, ds):
    def first_line(p):
        for l in c.b.cat(p):
            return l
    hp = []
    for name, src in (("tx_header.csv", "paysim.csv" if ds == "paysim" else "train_transaction.csv"),
                      ("id_header.csv", "train_identity.csv")):
        if name == "id_header.csv" and ds == "paysim":
            continue
        f = c.local("headers", ds, name)
        open(f, "w").write(first_line(c.raw(ds, src)))
        hp.append(f)
    return hp


# ============================================================================== stage: features (Jobs 1-3)
def cmd_features(c, a):
    ds, b, S = a.dataset, c.b, lambda *p: c.stage(a.dataset, *p)
    hdr = header_files(c, ds)
    margs = ["--dataset", ds, "--tx-header", "tx_header.csv"] + (["--id-header", "id_header.csv"] if ds == "ieee" else [])
    raw_in = [c.raw(ds, "paysim.csv")] if ds == "paysim" else [c.raw(ds, "train_transaction.csv"), c.raw(ds, "train_identity.csv")]
    # Job 1: clean + de-duplicate + identity join + validate
    b.run_job("job1_clean", raw_in, S("clean"), [PY, "job1_clean_mapper.py"] + margs, [PY, "job1_clean_reducer.py"] + margs,
              files=COMMON + mp("schema.py", "job1_clean_mapper.py", "job1_clean_reducer.py") + hdr, reduces=c.R)
    # Job 2: stateless type-aware encoding (map-only)
    b.run_job("job2_encode", [S("clean")], S("enc"), [PY, "job2_encode_mapper.py"],
              files=COMMON + mp("job2_encode_mapper.py"))
    # Job 3a: causal sliding windows (secondary sort: key = entity, bucket, kind)
    b.run_job("job3_window", [S("enc")], S("winfeat"), [PY, "job3_window_mapper.py"], [PY, "job3_window_reducer.py"],
              combiner=[PY, "job3_window_combiner.py"], files=COMMON + mp("job3_window_mapper.py", "job3_window_reducer.py", "job3_window_combiner.py"),
              reduces=c.R, key_fields=3, sort_spec="-k1,1 -k2,2n -k3,3", part_fields=1)
    # Job 3b: join window features back to the encoded record by transaction id
    b.run_job("job3_join", [S("enc"), S("winfeat")], S("feat"), [PY, "job3_join_mapper.py"], [PY, "job3_join_reducer.py"],
              files=COMMON + mp("job3_join_mapper.py", "job3_join_reducer.py"), reduces=c.R)
    n = b.count_lines(S("feat"))
    print("features ready: %d records in %s" % (n, S("feat")))
    if b.counters:
        print("counters:", b.counters)


# ============================================================================== stage: split
def split_bounds(c, ds, featset, mode):
    if mode == "paper" and ds == "paysim":
        return [(-1e18, 521), (521, 596), (596, 1e18)]
    t = np.array([float(l.split("\t", 2)[1]) for l in c.b.cat(c.stage(ds, featset))])
    q70, q80 = np.quantile(t, [0.70, 0.80])
    return [(-1e18, float(q70)), (float(q70), float(q80)), (float(q80), 1e18)]


def cmd_split(c, a):
    for fs in ([a.featset] if a.featset else ["enc", "feat"]):
        bounds = split_bounds(c, a.dataset, fs, a.split_mode)
        for name, (lo, hi) in zip(("train0", "calib", "test"), bounds):
            c.b.run_job("split_" + name, [c.stage(a.dataset, fs)], c.stage(a.dataset, fs + "_" + name),
                        [PY, "split_mapper.py", "--lo=%s" % lo, "--hi=%s" % hi], files=mp("split_mapper.py"))
        print(fs, "split:", [(n, c.b.count_lines(c.stage(a.dataset, fs + "_" + n))) for n in ("train0", "calib", "test")])


# ============================================================================== stage: partition / SMOTE / prep
def prepare_train(c, a, v, seed):
    """Partition the training split into K partitions (random or stratified) and optionally apply SMOTE.
       Returns (feature set name, HDFS directory holding the K training partitions)."""
    ds, fs = a.dataset, "feat" if v["windows"] else "enc"
    part = c.stage(ds, "%s_train_%s" % (fs, v["partitioner"]))
    if not c.b.exists(part):                       # seed-independent, so it is built once and reused
        c.b.run_job("partition_" + v["partitioner"], [c.stage(ds, fs + "_train0")], part,
                    [PY, "repartition_mapper.py", "--mode", v["partitioner"], "--partitions", str(c.K)],
                    [PY, "strip_key_reducer.py"], files=COMMON + mp("repartition_mapper.py", "strip_key_reducer.py"), reduces=c.K)
    train = part
    if v["smote"]:                                 # synthetic minority rows, training partitions only, one mapper per partition
        train = part + "_smote_s%d" % seed
        c.b.run_job("job4_smote", [part], train,
                    [PY, "job4_smote_mapper.py", "--ratio", str(a.smote_ratio), "--k", "5", "--seed", str(seed)],
                    files=COMMON + mp("job4_smote_mapper.py"), whole_files=True)
    return fs, train


def prep(c, a, train_dir):
    out = train_dir + "_prep"
    c.b.run_job("prep", [train_dir], out, [PY, "prep_mapper.py", "--sample-pct", str(a.sample_pct)], [PY, "prep_reducer.py"],
                files=COMMON + mp("prep_mapper.py", "prep_reducer.py"), reduces=1)
    cnt, sample = {}, []
    for l in c.b.cat(out):
        p = l.rstrip("\n").split("\t")
        if p[0] == "C": cnt[int(p[1])] = int(p[2])
        else: sample.append([float(x) for x in p[1:]])
    c.b.rm(out)
    return cnt, np.array(sample)


# ============================================================================== stage: run (train, calibrate, score)
def score_job(c, a, ds, fs, split, out, mtype, model_file, cal_file):
    files = [os.path.join(TR, "score_mapper.py"), os.path.join(TR, "gbt_core.py"), os.path.join(TR, "rf_core.py"), model_file]
    cmd = [PY, "score_mapper.py", "--type", mtype, "--model", os.path.basename(model_file), "--tau", a.tau]
    if cal_file:
        cmd += ["--calibrator", os.path.basename(cal_file)]; files.append(cal_file)
    c.b.run_job("score_" + split, [c.stage(ds, fs + "_" + split)], out, cmd, files=files)


def cmd_run(c, a):
    v = dict(VARIANTS[a.variant]) if a.variant else {}
    for k in ("windows", "smote", "cost", "platt"):
        if getattr(a, k) is not None: v[k] = getattr(a, k)
    if a.partitioner: v["partitioner"] = a.partitioner
    v = {**VARIANTS["S5"], **v}
    name = a.name or a.variant or ("dist-" + a.model)
    for seed in seeds_arg(a.seeds):
        t0 = time.time()
        print("== %s | %s | seed %d | %s" % (a.dataset, name, seed, v))
        rd = c.local("runs", a.dataset, name, "seed%d" % seed, "x")[:-1]
        fs, train = prepare_train(c, a, v, seed)
        cnt, sample = prep(c, a, train)
        n0, n1 = cnt.get(0, 0), cnt.get(1, 0)
        N = n0 + n1
        w1, w0 = (N / (2.0 * n1), N / (2.0 * n0)) if v["cost"] else (1.0, 1.0)         # Eq. 9
        print("  training rows %d (fraud %d), class weights w1=%.3f w0=%.3f" % (N, n1, w1, w0))
        if a.model == "lgbm":                    # SN-LGBM+F: one machine, but the SAME training partitions (after SMOTE),
            import lightgbm as lgb               # the SAME class weights (Eq. 9), calibration and scoring path as Dist-GBT
            _, ytr, Xtr = C.parse_lines(c.b.cat(train))
            clf = lgb.LGBMClassifier(n_estimators=a.trees, learning_rate=a.lr, max_depth=a.depth, num_leaves=2 ** a.depth,
                                     subsample=a.subsample, subsample_freq=1, colsample_bytree=a.colsample,
                                     min_child_samples=a.min_leaf, reg_lambda=a.lam, random_state=seed, n_jobs=-1, verbose=-1)
            clf.fit(Xtr, ytr, sample_weight=np.where(ytr == 1, w1, w0))
            model_file = os.path.join(rd, "lgbm.txt"); clf.booster_.save_model(model_file)
            raw = {}
            for split in ("calib", "test"):
                ids, ys, Xs = C.parse_lines(c.b.cat(c.stage(a.dataset, fs + "_" + split)))
                raw[split] = (ids, ys, clf.predict_proba(Xs)[:, 1])
            cal = driver.fit_platt(raw["calib"][2], raw["calib"][1]) if v["platt"] else None
            if cal:
                json.dump(cal, open(os.path.join(rd, "calibrator.json"), "w"))
                print("  Platt: A=%.4f B=%.4f" % (cal["A"], cal["B"]))
            tau = np.asarray([float(x) for x in a.tau.split(",")])
            BANDS = ["PASS", "ALERT", "CASE", "ESCALATE"]
            for split, (ids, ys, r) in raw.items():
                pr = driver.apply_platt(r, cal) if cal else r
                band = np.searchsorted(tau, pr, side="right")
                f = os.path.join(rd, split + ".tsv")
                with open(f, "w") as fh:
                    for i in range(len(ys)):
                        fh.write("%s\t%d\t%.8g\t%.8g\t%s\n" % (ids[i], ys[i], r[i], pr[i], BANDS[band[i]]))
                dst = "/hfds/scores/%s/%s/seed%d/%s" % (a.dataset, name, seed, split)
                c.b.rm(dst); c.b.mkdir(dst); c.b.put(f, dst + "/part-00000")
            c.b.put(model_file, "/hfds/model/%s/%s/seed%d/lgbm.txt" % (a.dataset, name, seed))
            json.dump(dict(variant=v, n_train=N, n_fraud=n1, w1=w1, w0=w0, seconds=time.time() - t0), open(os.path.join(rd, "meta.json"), "w"))
            print("  done in %.1fs" % (time.time() - t0))
            continue
        if a.model == "gbt":
            edges = C.make_edges(sample, a.nbins)
            params = dict(trees=a.trees, depth=a.depth, lr=a.lr, subsample=a.subsample, colsample=a.colsample,
                          min_leaf=a.min_leaf, lam=a.lam, nbins=a.nbins)
            exe = driver.DirectExecutor(c.b.cat(train), edges, a.nbins) if a.executor == "direct" else \
                driver.StreamingExecutor(c.b, train, rd, "%s_%s_%d" % (a.dataset, name, seed))
            model = driver.train_gbt(exe, edges, sample.shape[1], w1, w0, seed, params, rd)
            model_file = os.path.join(rd, "model.json"); json.dump(model, open(model_file, "w"))
        else:
            out = train + "_rf"
            c.b.run_job("rf_subforests", [train], out,
                        [PY, "rf_mapper.py", "--trees", str(a.trees), "--partitions", str(c.K), "--seed", str(seed),
                         "--class-weight", "balanced" if v["cost"] else "none"],
                        files=[os.path.join(TR, f) for f in ("rf_mapper.py", "rf_core.py", "gbt_core.py")], whole_files=True)
            forests = [rf_core.loads(l.rstrip("\n").split("\t")[2]) for l in c.b.cat(out)]
            c.b.rm(out)
            model_file = os.path.join(rd, "forest.pkl"); open(model_file, "w").write(rf_core.dumps(rf_core.MergedForest(forests)))
        cal_file = None
        scores = "/hfds/scores/%s/%s/seed%d" % (a.dataset, name, seed)
        if v["platt"]:                                   # calibrator is fitted on the calibration split ONLY
            tmp = "/hfds/tmp/%s_%s_%d_calraw" % (a.dataset, name, seed)
            score_job(c, a, a.dataset, fs, "calib", tmp, a.model, model_file, None)
            rows = [l.rstrip("\n").split("\t") for l in c.b.cat(tmp)]; c.b.rm(tmp)
            cal = driver.fit_platt(np.array([float(r[2]) for r in rows]), np.array([int(r[1]) for r in rows]))
            cal_file = os.path.join(rd, "calibrator.json"); json.dump(cal, open(cal_file, "w"))
            print("  Platt: A=%.4f B=%.4f" % (cal["A"], cal["B"]))
        for split in ("calib", "test"):
            score_job(c, a, a.dataset, fs, split, scores + "/" + split, a.model, model_file, cal_file)
        c.b.put(model_file, "/hfds/model/%s/%s/seed%d/%s" % (a.dataset, name, seed, os.path.basename(model_file)))
        json.dump(dict(variant=v, n_train=N, n_fraud=n1, w1=w1, w0=w0, seconds=time.time() - t0), open(os.path.join(rd, "meta.json"), "w"))
        print("  done in %.1fs" % (time.time() - t0))


# ============================================================================== stage: baselines / evaluate
def fetch_scores(c, ds, method, seeds):
    for s in seeds:
        for split in ("calib", "test"):
            src = "/hfds/scores/%s/%s/seed%d/%s" % (ds, method, s, split)
            if c.b.exists(src):
                c.b.get(src, c.local("scores", ds, method, "seed%d" % s, split + ".tsv"))


def cmd_baselines(c, a):
    ds, fs = a.dataset, "feat"
    exp = c.local("export", ds, "x")[:-1]
    for sp in ("train0", "calib", "test"):
        c.b.get(c.stage(ds, "%s_%s" % (fs, sp)), os.path.join(exp, sp + ".tsv"))
    subprocess.run([PY, os.path.join(BL, "train_single_node.py"), "--data", exp, "--out", os.path.join(c.work, "scores", ds),
                    "--methods", a.methods, "--seeds", a.seeds, "--trees", str(a.trees), "--suffix=" + a.suffix]
                   + (["--platt"] if a.platt else []), check=True)


def cmd_evaluate(c, a):
    seeds = seeds_arg(a.seeds)
    methods = a.methods.split(",")
    for m in methods:
        fetch_scores(c, a.dataset, m, seeds)
    out = c.local("results", a.dataset + a.tag, "x")[:-1]     # tag keeps main results and ablation apart
    subprocess.run([PY, os.path.join(EV, "evaluate.py"), "--scores", os.path.join(c.work, "scores", a.dataset), "--methods", a.methods,
                    "--reference", a.reference or methods[0], "--out", out, "--seeds", a.seeds], check=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--backend", choices=["local", "hadoop"], default="local")
    ap.add_argument("--work", default="work")
    ap.add_argument("--partitions", type=int, default=32, help="K training partitions")
    ap.add_argument("--reduces", type=int, default=32, help="reduce tasks for shuffle jobs")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("ingest"); p.add_argument("--dataset", required=True, choices=["paysim", "ieee"]); p.add_argument("--file", required=True); p.add_argument("--identity")
    p = sub.add_parser("features"); p.add_argument("--dataset", required=True, choices=["paysim", "ieee"])
    p = sub.add_parser("split"); p.add_argument("--dataset", required=True, choices=["paysim", "ieee"]); p.add_argument("--featset", choices=["enc", "feat"])
    p.add_argument("--split-mode", choices=["paper", "quantile"], default="paper")
    p = sub.add_parser("run"); p.add_argument("--dataset", required=True, choices=["paysim", "ieee"])
    p.add_argument("--model", choices=["gbt", "rf", "lgbm"], default="gbt"); p.add_argument("--variant", choices=sorted(VARIANTS)); p.add_argument("--name")
    p.add_argument("--seeds", default="1"); p.add_argument("--executor", choices=["streaming", "direct"], default="streaming")
    p.add_argument("--windows", type=int, choices=[0, 1]); p.add_argument("--smote", type=int, choices=[0, 1])
    p.add_argument("--cost", type=int, choices=[0, 1]); p.add_argument("--platt", type=int, choices=[0, 1])
    p.add_argument("--partitioner", choices=["random", "stratified"]); p.add_argument("--smote-ratio", type=float, default=0.10)
    p.add_argument("--trees", type=int, default=500); p.add_argument("--depth", type=int, default=7); p.add_argument("--lr", type=float, default=0.05)
    p.add_argument("--subsample", type=float, default=0.8); p.add_argument("--colsample", type=float, default=0.8)
    p.add_argument("--min-leaf", type=int, default=5); p.add_argument("--lam", type=float, default=1.0); p.add_argument("--nbins", type=int, default=64)
    p.add_argument("--sample-pct", type=int, default=2); p.add_argument("--tau", default="0.30,0.60,0.85")
    p = sub.add_parser("baselines"); p.add_argument("--dataset", required=True); p.add_argument("--methods", default="sn-xgboost,sn-lightgbm,sn-rf,lr")
    p.add_argument("--seeds", default="1"); p.add_argument("--trees", type=int, default=500)
    p.add_argument("--platt", type=int, choices=[0, 1], default=0, help="Platt-calibrate baselines on the calibration split")
    p.add_argument("--suffix", default="", help="suffix for the output method names, e.g. -platt")
    p = sub.add_parser("evaluate"); p.add_argument("--dataset", required=True); p.add_argument("--methods", required=True)
    p.add_argument("--reference"); p.add_argument("--seeds", default="1")
    p.add_argument("--tag", default="", help="results go to results/<dataset><tag>, e.g. --tag=_ablation")
    a = ap.parse_args()
    c = Ctx(a)
    {"ingest": cmd_ingest, "features": cmd_features, "split": cmd_split, "run": cmd_run,
     "baselines": cmd_baselines, "evaluate": cmd_evaluate}[a.cmd](c, a)


if __name__ == "__main__":
    main()
