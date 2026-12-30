"""Histogram-based distributed gradient-boosted trees (Dist-GBT) - pure numpy core.

Design (one boosting round = D MapReduce jobs, D = max_depth):
  map    : every partition routes its rows to the current level's nodes and emits, per (node, feature),
           a histogram of [sum gradient, sum hessian, row count] over `nbins` quantile bins;
  reduce : histograms of the same (node, feature) are summed (an associative operation, so a combiner is valid);
  driver : scans the summed histograms for the split of maximal XGBoost-style gain, writes it into the tree and
           starts the next level. After D levels leaf weights are  -G/(H+lambda) * learning_rate.
The same functions run (a) in-process (DirectExecutor), (b) inside Hadoop Streaming mappers/reducers."""
import json
import numpy as np

CAT_OFFSET = 1_000_000
META = 5


# ----------------------------------------------------------------------------- data
def parse_lines(lines):
    txid, y, rows = [], [], []
    for l in lines:
        p = l.rstrip("\n").split("\t")
        if len(p) <= META:
            continue
        txid.append(p[0]); y.append(int(p[2]))
        rows.append(p[META:])
    X = np.asarray(rows, dtype=np.float64) if rows else np.zeros((0, 0))
    return txid, np.asarray(y, dtype=np.int8), X


def txid_hash(txid):
    import zlib
    return np.array([zlib.crc32(t.encode()) & 0xFFFFFFFF for t in txid], dtype=np.uint64)


def make_edges(sample, nbins=64):
    """Quantile cut points per feature (at most nbins-1 distinct edges)."""
    qs = np.linspace(0, 1, nbins + 1)[1:-1]
    edges = []
    for f in range(sample.shape[1]):
        e = np.unique(np.quantile(sample[:, f], qs))
        edges.append(e.tolist())
    return edges


def bin_matrix(X, edges):
    Xb = np.empty(X.shape, dtype=np.uint8)
    for f, e in enumerate(edges):
        Xb[:, f] = np.searchsorted(np.asarray(e), X[:, f], side="left")
    return Xb


def row_mask(h, seed, tree, frac):
    """Deterministic Bernoulli row subsample that depends only on the transaction id, not on the layout."""
    salt = np.uint64((seed * 1000003 + tree * 7919 + 17) & 0xFFFFFFFF)
    z = ((h ^ salt) * np.uint64(2654435761)) & np.uint64(0xFFFFFFFF)
    return (z.astype(np.float64) / 4294967296.0) < frac


# ----------------------------------------------------------------------------- trees
def new_tree(depth):
    m = 2 ** (depth + 1) - 1
    return {"feat": [-1] * m, "bin": [0] * m, "thr": [0.0] * m, "val": [0.0] * m}


def route(Xb, tree, levels):
    feat = np.asarray(tree["feat"]); bn = np.asarray(tree["bin"])
    node = np.zeros(len(Xb), dtype=np.int64)
    ar = np.arange(len(Xb))
    for _ in range(levels):
        f = feat[node]
        go = Xb[ar, np.maximum(f, 0)] > bn[node]
        node = np.where(f >= 0, 2 * node + 1 + go, node)
    return node


def tree_value_binned(Xb, tree, depth):
    return np.asarray(tree["val"])[route(Xb, tree, depth)]


def margins_binned(Xb, model, upto=None):
    F = np.zeros(len(Xb))
    for t in model["trees"][:upto]:
        F += tree_value_binned(Xb, t, model["depth"])
    return F


def margins_raw(X, model):
    """Score raw (unbinned) rows using real-valued thresholds (used when scoring)."""
    F = np.zeros(len(X)); D = model["depth"]
    ar = np.arange(len(X))
    for t in model["trees"]:
        feat = np.asarray(t["feat"]); thr = np.asarray(t["thr"]); node = np.zeros(len(X), dtype=np.int64)
        for _ in range(D):
            f = feat[node]
            go = X[ar, np.maximum(f, 0)] > thr[node]
            node = np.where(f >= 0, 2 * node + 1 + go, node)
        F += np.asarray(t["val"])[node]
    return F


def sigmoid(z):
    return 1.0 / (1.0 + np.exp(-np.clip(z, -35, 35)))


# ----------------------------------------------------------------------------- map side
def partition_histograms(Xb, y, h, F, tree, job):
    """Per-partition histograms for one level. Returns {(local_node, feature): array(nbins, 3)}."""
    level, feats, nb = job["level"], job["feats"], job["nbins"]
    w = np.where(y == 1, job["w_pos"], job["w_neg"]).astype(np.float64)
    p = sigmoid(F)
    g = w * (p - y); hs = np.maximum(w * p * (1 - p), 1e-12)
    node = route(Xb, tree, level)
    active = (node >= 2 ** level - 1) & row_mask(h, job["seed"], job["tree_idx"], job["subsample"])
    local = (node - (2 ** level - 1))[active]
    g, hs = g[active], hs[active]
    n_loc = 2 ** level
    out = {}
    for f in feats:
        idx = local * nb + Xb[active, f]
        G = np.bincount(idx, weights=g, minlength=n_loc * nb)
        H = np.bincount(idx, weights=hs, minlength=n_loc * nb)
        C = np.bincount(idx, minlength=n_loc * nb).astype(np.float64)
        arr = np.stack([G, H, C], axis=1).reshape(n_loc, nb, 3)
        for n in range(n_loc):
            if arr[n, :, 2].sum() > 0:
                out[(n, f)] = arr[n]
    return out


def hist_to_lines(h):
    for (n, f), a in h.items():
        yield "%d:%d\t%s" % (n, f, " ".join("%.12g" % v for v in a.ravel()))


def lines_to_hist(lines, nb):
    out = {}
    for l in lines:
        k, v = l.rstrip("\n").split("\t")
        n, f = map(int, k.split(":"))
        a = np.array(v.split(), dtype=np.float64).reshape(nb, 3)
        out[(n, f)] = out[(n, f)] + a if (n, f) in out else a
    return out


# ----------------------------------------------------------------------------- driver side
def find_splits(hists, level, feats, lam, min_leaf, totals):
    """Return {global_node: (feature, bin, gain, left_totals, right_totals)} and fill `totals` for the root."""
    best = {}
    for n in range(2 ** level):
        gnode = 2 ** level - 1 + n
        hf = [(f, hists[(n, f)]) for f in feats if (n, f) in hists]
        if not hf:
            continue
        tot = hf[0][1].sum(axis=0)
        totals.setdefault(gnode, tot)
        G, H, _ = totals[gnode]
        parent = G * G / (H + lam)
        for f, a in hf:
            cum = np.cumsum(a, axis=0)[:-1]
            tG, tH, tC = totals[gnode]
            GL, HL, CL = cum[:, 0], cum[:, 1], cum[:, 2]
            GR, HR, CR = tG - GL, tH - HL, tC - CL
            gain = 0.5 * (GL ** 2 / (HL + lam) + GR ** 2 / (HR + lam) - parent)
            gain = np.where((CL >= min_leaf) & (CR >= min_leaf), gain, -np.inf)
            if not len(gain):
                continue
            b = int(np.argmax(gain))
            if gain[b] > 1e-9 and (gnode not in best or gain[b] > best[gnode][2]):
                best[gnode] = (f, b, float(gain[b]), cum[b].copy(), np.array(totals[gnode]) - cum[b])
    return best


def finish_tree(tree, totals, lam, lr):
    for n, (G, H, _) in totals.items():
        if tree["feat"][n] < 0:
            tree["val"][n] = float(-G / (H + lam) * lr)
