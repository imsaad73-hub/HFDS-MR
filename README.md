# HFDS-MR implementation package

Runnable code for the manuscript "Scalable Detection of Financial Transaction Fraud Using Hadoop MapReduce and Distributed Risk Scoring":
Hadoop Streaming jobs (Python 3), an orchestrator, cluster configuration files, step scripts (Table C1 steps 1-10), baselines and evaluation.

* Start with **IMPLEMENTATION_GUIDE.md** (step-by-step workflow, record formats, what each job does, what was and was not tested).
* Quick check without a cluster (synthetic data, ~ a few minutes): `bash scripts/local_smoke_test.sh /tmp/hfds_smoke`
* Real cluster: `scripts/00_...` to `scripts/09_...` in order (or `run_all.sh` after steps 1-3), `BACKEND=hadoop` (default).

Version 1.1.0 (see `CHANGES.md`: SMOTE column bug fixed, SN-LGBM+F and Isolation Forest added, Brier/B_ref/BSS reported).
After steps 8 and 9, `work/paper_numbers.md` holds every number the manuscript needs.

Status: verified end to end with the local back-end on synthetic data (`docs/smoke_test_output.md`). Execution on a real Hadoop/YARN/HDFS/HBase
cluster and on the full PaySim / IEEE-CIS data has NOT been tested; the manuscript's reported numbers are not reproduced by the smoke test.
Requirements: Python 3 with numpy, pandas, scipy, scikit-learn (xgboost and lightgbm for those baselines and SN-LGBM+F); Java 11 + Hadoop 3.3.4 for the cluster.

License: MIT (see `LICENSE`). How to cite: see `CITATION.cff`.
