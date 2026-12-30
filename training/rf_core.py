"""Distributed random forest helpers: sub-forests are trained one per partition (map-only) and merged by
averaging class-probability votes of all trees (equivalent to one forest of B = sum of sub-forest sizes)."""
import base64, pickle
import numpy as np


class MergedForest:
    def __init__(self, forests):
        self.estimators = [e for f in forests for e in f.estimators_]

    def predict_proba1(self, X):
        X = np.asarray(X, dtype=np.float32)
        acc = np.zeros(len(X))
        for e in self.estimators:
            acc += e.predict_proba(X)[:, -1] if e.n_classes_ > 1 else 0.0
        return acc / max(1, len(self.estimators))


def dumps(obj):
    return base64.b64encode(pickle.dumps(obj, protocol=4)).decode("ascii")


def loads(s):
    return pickle.loads(base64.b64decode(s))
