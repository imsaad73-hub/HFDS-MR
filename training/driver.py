"""Driver-side logic of Dist-GBT / Dist-RF training and Platt calibration (runs on the gateway node).
   Executors answer one question: "give me the summed histograms for this level".
     DirectExecutor    - in-process (used for unit tests and for tiny experiments)
     StreamingExecutor - one MapReduce job per level through a Backend (local emulation or a Hadoop cluster)"""
import json, os, sys, time
import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import gbt_core as C

DEFAULTS = dict(trees=500, depth=7, lr=0.05, subsample=0.8, colsample=0.8, min_leaf=5, lam=1.0, nbins=64)


# ----------------------------------------------------------------------------- executors
class DirectExecutor:
    def __init__(self, lines, edges, nbins):
        txid, self.y, X = C.parse_lines(lines)
        self.h = C.txid_hash(txid)
        self.Xb = C.bin_matrix(X, edges)
        self.F = np.zeros(len(self.y))
        self.nt = 0

    def histograms(self, model, tree, job, model_path):
        while self.nt < len(model["trees"]):                     # incremental margins
            self.F += C.tree_value_binned(self.Xb, model["trees"][self.nt], model["depth"]); self.nt += 1
        return C.partition_histograms(self.Xb, self.y, self.h, self.F, tree, job)


class StreamingExecutor:
    """Runs the level job as Hadoop Streaming: mapper = gbt_hist_mapper.py, reducer/combiner = gbt_hist_reducer.py."""
    def __init__(self, backend, train_dir, workdir, tag):
        self.b, self.train_dir, self.wd, self.tag = backend, train_dir, workdir, tag
        self.n = 0

    def histograms(self, model, tree, job, model_path):
        job_path = os.path.join(self.wd, "job.json")
        json.dump({**job, "tree": tree}, open(job_path, "w"))
        out = "/hfds/tmp/%s/hist_%06d" % (self.tag, self.n); self.n += 1
        scripts = os.path.join(HERE, "gbt_hist_mapper.py"), os.path.join(HERE, "gbt_hist_reducer.py"), os.path.join(HERE, "gbt_core.py")
        self.b.run_job("gbt_hist_L%d" % job["level"], [self.train_dir], out,
                       mapper=["python3", "gbt_hist_mapper.py", "job.json", "model.json"],
                       reducer=["python3", "gbt_hist_reducer.py"], combiner=["python3", "gbt_hist_reducer.py"],
                       files=list(scripts) + [job_path, model_path], reduces=min(8, 2 ** job["level"] * 2), whole_files=True)
        h = C.lines_to_hist(self.b.cat(out), job["nbins"])
        self.b.rm(out)
        return h


# ----------------------------------------------------------------------------- Dist-GBT
def train_gbt(exe, edges, nfeat, w_pos, w_neg, seed, params, workdir, log=print):
    p = {**DEFAULTS, **params}
    rng = np.random.default_rng(seed)
    model = {"depth": p["depth"], "lr": p["lr"], "trees": []}
    model_path = os.path.join(workdir, "model.json")
    json.dump(model, open(model_path, "w"))
    t0 = time.time()
    for t in range(p["trees"]):
        k = max(1, int(round(p["colsample"] * nfeat)))
        feats = sorted(rng.choice(nfeat, k, replace=False).tolist())
        tree, totals = C.new_tree(p["depth"]), {}
        for level in range(p["depth"]):
            job = dict(level=level, feats=feats, nbins=p["nbins"], w_pos=w_pos, w_neg=w_neg, seed=seed,
                       tree_idx=t, subsample=p["subsample"], edges=edges)
            hists = exe.histograms(model, tree, job, model_path)
            best = C.find_splits(hists, level, feats, p["lam"], p["min_leaf"], totals)
            if not best:
                break
            for g, (f, b, gain, L, R) in best.items():
                tree["feat"][g], tree["bin"][g] = int(f), int(b)
                tree["thr"][g] = float(edges[f][b])
                totals[2 * g + 1], totals[2 * g + 2] = L, R
        C.finish_tree(tree, totals, p["lam"], p["lr"])
        model["trees"].append(tree)
        json.dump(model, open(model_path, "w"))
        if (t + 1) % 10 == 0 or t == 0:
            log("  tree %d/%d  (%.1fs)" % (t + 1, p["trees"], time.time() - t0))
    return model


# ----------------------------------------------------------------------------- calibration
def logit(p):
    p = np.clip(np.asarray(p, float), 1e-6, 1 - 1e-6)
    return np.log(p / (1 - p))


def fit_platt(raw, y):
    """Platt scaling  r = 1 / (1 + exp(A*s + B)),  s = logit(raw score);  fitted on the calibration split only."""
    from sklearn.linear_model import LogisticRegression
    y = np.asarray(y).astype(int)
    if len(np.unique(y)) < 2:
        raise SystemExit("Platt calibration needs both classes in the calibration split (found only %s)" % np.unique(y))
    s = logit(raw).reshape(-1, 1)
    lr = LogisticRegression(C=1e6, solver="lbfgs", max_iter=1000).fit(s, y)
    A, B = float(-lr.coef_[0, 0]), float(-lr.intercept_[0])
    # A, B follow Platt (1999): r = 1/(1+exp(A s + B)).  The manuscript writes r = sigma(A* s + B*), so A* = -A, B* = -B.
    return {"A": A, "B": B, "A_paper": -A, "B_paper": -B, "n_calib": int(len(y)), "n_pos": int(np.sum(y))}


def apply_platt(raw, cal):
    return 1.0 / (1.0 + np.exp(np.clip(cal["A"] * logit(raw) + cal["B"], -35, 35)))
