# HFDS-MR Implementation Guide (step by step)

Companion package of the manuscript *"Scalable Detection of Financial Transaction Fraud Using Hadoop MapReduce and Distributed Risk
Scoring"*. It implements the three-layer HFDS-MR architecture as a chain of **Hadoop Streaming** jobs (Python 3 mappers/reducers) driven
by one orchestrator. The numbering below follows Table C1 of Appendix C (steps 1-10).

> **Read this first: what has and has not been tested**
>
> | Part | Status |
> |---|---|
> | Every mapper / reducer / combiner, the orchestrator, training, calibration, scoring, evaluation | **Run end to end** with the *local back-end*, which emulates Hadoop Streaming (same programs, same sort + partition semantics), on **synthetic** PaySim-schema (20,000 rows) and IEEE-CIS-schema (8,000 rows) files. See `docs/smoke_test_output.md`. |
> | Causal window features | Checked against an independent pandas brute force: 9,156 (entity, transaction, window) triples, 0 mismatches. |
> | MapReduce (streaming) GBT executor vs. in-memory executor | Test scores are **identical** for the same seed. |
> | Real Hadoop 3.3.4 / YARN / HDFS cluster execution | **Not tested** (no Hadoop or Java was available where the package was built). The `hadoop` back-end builds standard `hadoop jar hadoop-streaming.jar ...` commands, but expect to debug site-specific details (paths, memory) on first run. |
> | HBase entity-risk table (Layer 3 online lookup) | Only a table-creation command is provided; **not tested**. The batch pipeline does not need it. |
> | Full PaySim (6,362,620 rows) / IEEE-CIS (590,540 rows) runs, Kaggle download scripts | **Not run** here. Row-count checks in `02_download_data.sh` tell you whether the download is complete. |
> | `sn-xgboost`, `sn-lightgbm` baselines | Code present; **skipped** in the smoke test because those modules were not installed. |
> | Numbers in the manuscript (e.g. PR-AUC 0.923) | Not reproduced by this package in this environment. Metrics printed by the smoke test are from synthetic data and mean nothing scientifically. |

---

## 1. Package layout

```
hfds_mr_package/
  conf/            Hadoop / YARN / HBase site files (Table C2 values), workers list
  scripts/         env.sh, 00_ ... 09_ step scripts (Table C1), run_all.sh, local_smoke_test.sh
  orchestrator/    hfds.py (CLI) and backends.py (LocalBackend, HadoopBackend)
  mapreduce/       Streaming jobs 1-4, split, repartition, prep  (feature engineering layer)
  training/        gbt_core.py, histogram mapper/reducer, driver.py, random-forest and scoring mappers
  baselines/       train_single_node.py  (XGBoost, LightGBM, RF, LR on one machine)
  evaluation/      evaluate.py (metrics, CI, tests), inspect_calibration.py
  tests/           synthetic data generators, causality test, partition-key test
  docs/            smoke_test_output.md
```

Mapping to the architecture layers: **Layer 1** (storage + feature engineering) = `mapreduce/` + HDFS; **Layer 2** (distributed
training + risk scoring) = `training/` + `orchestrator/`; **Layer 3** (detection + alerting) = score bands in `training/score_mapper.py`
(+ optional HBase table).

## 2. How the implementation works (concept first)

1. **Everything is a file transformation on HDFS.** Each stage reads a directory of tab-separated records and writes another one, so a
   run is reproducible and restartable. Logical paths are identical on both back-ends:
   `/hfds/raw/<ds>` -> `/hfds/stage/<ds>/{clean,enc,winfeat,feat,...}` -> `/hfds/scores/<ds>/<method>/seed<N>/{calib,test}`.
2. **The orchestrator (`hfds.py`) is the "driver"**. It launches one Streaming job per step, reads counters, and for GBT performs the
   tree-growing loop (Section 6).
3. **Backends.** `LocalBackend` runs `mapper | sort | reducer` on one machine (used for tests). `HadoopBackend` submits the same
   scripts through `hadoop jar hadoop-streaming-*.jar` with `-files`, `-D` options, and the key-field partitioner/comparator.
4. **Record formats** (tab-separated, no header):

| Stage | Columns |
|---|---|
| `clean` (Job 1 out) | `txid  t  label  e1  e2  amount  feature_1 ... feature_d` (raw strings; `t` = hours; `e1`,`e2` = the two entities: sender/recipient for PaySim, card/address for IEEE-CIS) |
| `enc` (Job 2 out) | `txid t label e1 e2 amount log1p(amount) enc(feature_1)...` (numbers kept, strings -> `1,000,000 + crc32 mod 65536`, blank -> -1; no scaling because the models are tree-based) |
| `winfeat` (Job 3 out) | `txid  role  15 numbers` (role 0 / 1) |
| `feat` (Job 3 join out) | `enc` columns + 15 window features for e1 + 15 for e2. Window columns per role: `cnt, sum, avg, std, vel` x windows 1 h / 24 h / 168 h. PaySim `feat` = 45 columns |
| `scores` | `txid  label  raw  prob  band` |

   The first 5 columns (`txid t label e1 e2`) are metadata; the numeric block starts at column 5 (`META_COLS` in `common.py`).

## 3. Step-by-step execution (Table C1)

Run from the package root. All scripts source `scripts/env.sh`; override settings through environment variables
(`BACKEND=local|hadoop`, `DATASET=paysim|ieee`, `K=32`, `R_TASKS=32`, `SEEDS=1-30`, `DATA_DIR`, `WORK`, `HADOOP_HOME`, `HBASE_HOME`).

| Step | Table C1 task | Script | What it does |
|---|---|---|---|
| 1 | Cluster prerequisites | `scripts/00_install_prereqs.sh` (every host) | Java 11, Python 3; numpy + scikit-learn on all hosts (the streaming tasks on the workers need them); pandas, scipy, matplotlib, kaggle, xgboost, lightgbm on the driver; downloads Hadoop 3.3.4 and HBase 2.5.6 into `/opt` |
| 2 | Configure and start the cluster | `scripts/01_configure_cluster.sh` (management node; set `NAMENODE_HOST`) | Copies `conf/*` (replacing `NAMENODE_HOST`), syncs to the workers, formats HDFS (first start only), starts HDFS + YARN, prints the verification commands |
| 3 | Download data | `scripts/02_download_data.sh` | Kaggle `ealaxi/paysim1` and `ieee-fraud-detection`; fails if the row counts differ from 6,362,620 and 590,540 |
| 4 | Ingest into HDFS | `scripts/03_ingest_hdfs.sh` | Creates `/hfds/...`, uploads the raw files, runs `hdfs fsck`, creates the HBase table `entity_risk` |
| 5 | Feature pipeline | `scripts/04_run_feature_pipeline.sh` | Jobs 1-3 (clean, encode, window features, join) |
| 6 | Temporal split | `scripts/05_split_and_smote.sh` | Chronological train / calibration / test split (partitioning and SMOTE depend on variant and seed, so they run lazily inside step 7) |
| 7 | Train, calibrate and score | `scripts/06_train_models.sh` | Dist-GBT and Dist-RF (variant S5) for every seed: partition, SMOTE, class weights, boosting / forests, Platt fit, scoring of the calibration and test splits |
| 8 | Inspect calibration and bands | `scripts/07_calibrate_score.sh` | Fetches the score files and prints Platt A and B (mean +- SD over seeds) and the transactions / frauds per band |
| 9 | Evaluate | `scripts/08_evaluate.sh` | Single-node baselines, metrics, bootstrap CIs, Mann-Whitney U (Bonferroni), Cohen's d |
| 10 | Ablation | `scripts/09_ablation.sh` | Variants S0 ... S5 (Section 6.7 / Table 8) |
| - | Whole pipeline | `scripts/run_all.sh` | Runs steps 4-10 for `$DATASET` (steps 1-3 are one-time set-up; run them first) |

Step 3 needs a Kaggle API token (`~/.kaggle/kaggle.json`) and, for IEEE-CIS, acceptance of the competition rules on kaggle.com.

Verification commands after the cluster is up (step 2): `hdfs dfsadmin -report` (8 live DataNodes), `yarn node -list` (8 NodeManagers),
`mapred queue -list` (queues `default` 40 % and `fraud` 60 %), `hdfs fsck /hfds/raw -files -blocks` (HEALTHY, replication 3).

Smallest possible trial (no cluster): `bash scripts/local_smoke_test.sh /tmp/hfds_smoke` (synthetic data, a few minutes).

### Cluster configuration values (Table C2)

`conf/` holds: HDFS block size 134,217,728 B (128 MB), replication 3; YARN NodeManager 65,536 MB and 12 vcores per node (8 workers),
scheduler minimum allocation 16,384 MB and maximum 3 vcores; Capacity Scheduler queues `default` 40 % / `fraud` 60 % (jobs are submitted
to `fraud`); map container 4,096 MB, reduce container 8,192 MB; workers file `worker1 ... worker8`. Replace `NAMENODE_HOST` in the XML files.

## 4. Layer 1: Feature engineering jobs (what each program does)

### Job 1 - clean, de-duplicate, join, validate (`job1_clean_mapper.py`, `job1_clean_reducer.py`)
* **Map:** parse CSV (quote-aware), drop header and malformed rows (counter `skipped_rows`), key = transaction id. PaySim has no id, so the key
  is a hash of the whole row (exact duplicates collapse). IEEE-CIS key = `TransactionID`; rows read from the identity file are tagged `I`,
  transaction rows `T` (a *reduce-side join*).
* **Reduce:** one group per key: keep the first `T` row and first `I` row, merge them, count extra copies in `duplicates_collapsed`
  (per record kind), build the canonical record through `schema.py` (PaySim adds balance-error features `errBalOrig`, `errBalDest`), reject
  invalid label/amount (counter `invalid_rows`).
* Datasets are plugged in through `schema.py`; to add a dataset write one class with `build()` and `txid()`.

### Job 2 - type-aware encoding (`job2_encode_mapper.py`, map-only)
Stateless, so it needs no shuffle: numerics stay numeric, strings are hashed to a 65,536-bucket code, blanks become -1, and `log1p(amount)` is added.

### Job 3 - causal sliding-window features (`job3_window_*`, `job3_join_*`)
Goal: for each transaction, statistics of the *previous* activity of its sender and recipient over 1 h, 24 h and 168 h.
1. **Window mapper** emits per transaction and role two records under the key `role:entity`: a **Q** record (query, kind 0) and an **A** record (the transaction's contribution to its hourly bucket: count, sum, sum of squares, kind 1).
2. **Combiner** pre-adds the A records of the same (entity, bucket) before the shuffle.
3. **Shuffle with a composite key.** The partitioner uses only the entity (all records of an entity go to one reducer); the comparator sorts by (entity, bucket numerically, kind). This is a **secondary sort**: within an entity, buckets arrive in time order and, inside a bucket, A records come before Q.
4. **Window reducer** keeps a deque of completed buckets. A query in bucket `b` aggregates buckets `[b-w, b-1]` only - the transaction's own hour and anything later are never included, so **no future information leaks** (verified by `tests/test_window_causality.py`). Output per window: `cnt, sum, avg, std, vel = cnt/w`.
5. **Join job** gathers the encoded record (tag `E`) and the role-0 and role-1 window vectors (`F0`, `F1`; zeros when an entity is missing) into the final `feat` record.

Because windows use hourly buckets, a transaction sees all *completed earlier hours* of its entity (a deliberate, documented approximation of an exact time-based window).

### Split (`split_mapper.py`)
Chronological, never random: PaySim (`--split-mode paper`) train = steps 1-520, calibration = 521-595, test = 596-744; IEEE-CIS (and the
smoke test, `--split-mode quantile`) 0.70 / 0.80 quantiles of time. Both `enc` (no windows; used by ablation variant S0) and `feat` are split.

### Partitioning into K partitions (`repartition_mapper.py`, `strip_key_reducer.py`)
Training data is spread over K = 32 partitions, one per mapper of the training jobs.
* **stratified** (S2-S5): fraud rows are dealt round-robin over the K partitions (each partition receives the same number of frauds, +-1 per mapper), legitimate rows are co-located by the hash of the sender/card entity.
* **random** (S0, S1): hash of the transaction id.
* The partition is made through the shuffle key: a key table makes Java's default `HashPartitioner` (`Text.hashCode() mod K`) route key `r` to reducer `r`, so no custom Java class is needed (verified in Python by `tests/test_partition_keys.py`, **not** on a real cluster).

### Job 4 - distributed SMOTE (`job4_smote_mapper.py`, map-only)
Applied to the **training split only**. One mapper = one partition (`split.minsize` is set so a file is never divided), so synthetic fraud
rows are interpolated only between fraud neighbours of the same partition (k = 5) - no cross-partition leakage. The target minority share
is 10 % per partition: `s = (p*N - n_min) / (1 - p)` synthetic rows. Hashed categorical codes are copied, not interpolated.

### Prep (`prep_mapper.py`, `prep_reducer.py`)
Map job over the training partitions: emits class counts (`C` records, used for the weights) and a deterministic hash sample of the numeric features (`S` records, `--sample-pct` percent of the rows, default 2). The driver turns the sample into 64 quantile bin edges per feature (`make_edges`).

## 5. Layer 2: Distributed training

### Dist-GBT (histogram gradient boosting, `training/gbt_core.py`, `gbt_hist_*`, `driver.py`)
For every tree the driver grows the tree level by level; **one level = one MapReduce job**:
1. **Mapper** (one per partition): bins its rows, computes the current margin from the finished trees, derives gradient `g` and Hessian `h` of the weighted logistic loss, and emits `node:feature -> histogram (64 bins x [G, H, count])` for the nodes of the current level. Row subsampling (80 %) is a deterministic hash of (transaction id, tree, seed), independent of how rows are partitioned, and column subsampling (80 %) is drawn per tree, so every mapper makes the same choice.
2. **Combiner / reducer** (`gbt_hist_reducer.py`, associative) sum histograms of the same key over all partitions.
3. **Driver** (`find_splits`): scans the summed histograms, picks for every node the split with the largest gain `0.5 * [G_L^2/(H_L+lambda) + G_R^2/(H_R+lambda) - G^2/(H+lambda)]` (min leaf = 5 rows on each side, lambda = 1); writes the new level into `job.json`.
After depth D = 7 the leaves get weights `-G/(H+lambda)` scaled by the learning rate 0.05; the tree is appended to `model.json` (shipped to mappers through the distributed cache) and the next tree starts.
Defaults (Table A1): 500 trees, depth 7, lr 0.05, subsample 0.8, colsample 0.8, min leaf 5, lambda 1.

**Cost warning:** one tree = D jobs, so one 500-tree seed = about 3,500 Streaming jobs, and R = 30 seeds multiplies that. Job start-up
latency dominates. `--executor direct` computes the same histograms in memory in one process (the smoke test shows it gives identical scores);
use it for development and for sanity checks, not as a distributed result.

**Class weights (Eq. 9):** with cost-sensitive learning on (`cost=1`), `w1 = N/(2*N1)`, `w0 = N/(2*N0)` computed from the (post-SMOTE) training counts in the prep job; with `cost=0` both weights are 1.

### Dist-RF (`rf_mapper.py`, `rf_core.py`)
Map-only: each partition trains a scikit-learn sub-forest with `trees(p) = B // K (+1 for the first B mod K partitions)` trees on its own
data; the driver merges the K sub-forests into one forest (500 trees; depth None, sqrt(d) features, min leaf 5, balanced).

## 6. Layer 3: Calibration, scoring and alerting

1. **Raw score** of every transaction of the calibration and test splits is produced by a map-only scoring job (`score_mapper.py`) using the final model.
2. **Platt scaling** (`driver.fit_platt`): a 1-D logistic regression `prob = sigmoid(-(A*m + B))` is fitted on the **calibration split only**, where `m = logit(raw)` is the model margin. This is the standard Platt formulation; it differs slightly from calibrating `sigmoid(F)` directly. Sign convention: the code stores Platt's (A, B) with r = 1/(1+exp(A s + B)), so A < 0; the manuscript writes r = sigma(A* s + B*) with A* = -A and B* = -B (A* > 0). `calibrator.json` stores both (`A`, `B`, `A_paper`, `B_paper`) and `inspect_calibration.py` prints both. The smoke test prints finite A, B for every seed; `evaluation/inspect_calibration.py` reports them (mean +- SD over seeds).
3. **Risk bands** (configurable with `--tau`): PASS `prob < 0.30`; ALERT `0.30 <= prob < 0.60`; CASE `0.60 <= prob < 0.85`; ESCALATE `prob >= 0.85`. In the smoke test the fraud rate rises monotonically across bands (0.5 % -> 45 % -> 77 % -> 100 %).
4. **HBase entity-risk table** (optional online lookup): `create 'entity_risk','f'` is executed in step 4 for completeness; writing scores into it is outside the tested path.

## 7. Evaluation (`evaluation/evaluate.py`)

Inputs: calibration and test score files for each method and seed.
* Per seed: PR-AUC (average precision), ROC-AUC, Brier score, Recall@1 % FPR; F1 and MCC at the threshold that maximises F1 on the **calibration** split (never tuned on test).
* Per method: mean, SD and 95 % percentile-bootstrap CI (10,000 resamples) over the R seeds.
* Per pair against the reference method: two-sided Mann-Whitney U test with Bonferroni adjustment and Cohen's d.
* Outputs in `work/results/<dataset>/`: `per_seed_metrics.csv`, `summary_metrics.csv`, `significance_tests.csv`, `summary_metrics.md`.
* Baselines (`baselines/train_single_node.py`) train on the un-SMOTEd `feat_train0` split on the driver node: `sn-xgboost`, `sn-lightgbm` (need `pip install xgboost lightgbm`), `sn-rf`, `lr`.
  `iso` (Isolation Forest) is unsupervised. `--platt 1 --suffix=-platt` adds a Platt-calibrated copy of a baseline.
* SN-LGBM+F (same-features control): `hfds.py run --model lgbm --variant S5 --name SN-LGBM-F` trains LightGBM on one machine on the SAME stratified, SMOTE-augmented partitions as Dist-GBT, with the Eq. 9 class weights and Platt calibration.
* `evaluation/make_paper_tables.py --work work` writes `work/paper_numbers.md`: the cells of Tables 3, 4, 5, 7, the abstract numbers and the ESCALATE shares.

## 8. Ablation (Section 6.7)

`scripts/09_ablation.sh` runs `abl-S0 ... abl-S5`; each variant adds one component (flags in `hfds.py`, `VARIANTS`):

| Variant | windows | partitioner | SMOTE | cost-sensitive | Platt |
|---|---|---|---|---|---|
| S0 | no (`enc`) | random | no | no | no |
| S1 | yes | random | no | no | no |
| S2 | yes | stratified | no | no | no |
| S3 | yes | stratified | yes | no | no |
| S4 | yes | stratified | yes | yes | no |
| S5 (full HFDS-MR) | yes | stratified | yes | yes | yes |

Individual flags (`--windows --partitioner --smote --cost --platt`) override a variant.

## 9. Running one seed by hand (example, real cluster)

```bash
source scripts/env.sh                      # BACKEND=hadoop by default
$HFDS ingest   --dataset paysim --file $DATA_DIR/paysim/paysim.csv
$HFDS features --dataset paysim
$HFDS split    --dataset paysim --featset feat --split-mode paper
$HFDS split    --dataset paysim --featset enc  --split-mode paper
$HFDS run      --dataset paysim --model gbt --variant S5 --name Dist-GBT --seeds 1 --executor streaming
$HFDS evaluate --dataset paysim --methods Dist-GBT --seeds 1
```

## 10. Known limitations and honest caveats

* Hadoop execution is untested here (Section top). Typical first-run adjustments: `HADOOP_HOME`, the location of `hadoop-streaming-3.3.4.jar`, container memory in `mapred-site.xml`, Python interpreter name on workers.
* Streaming GBT needs ~3,500 jobs per seed; the full R = 30 study is a multi-day cluster job. Reduce `--seeds`, `--trees` or `--depth` for a pilot.
* The smoke-test metrics come from synthetic data and must not be reported as results.
* Windows are hourly-bucket approximations (completed hours only), and categorical features are hashed (collisions possible).
* The Platt fit uses the margin `logit(raw)` (see Section 6).
* The package reproduces the **method** described in the manuscript; matching the published numbers requires running it on the real datasets on a cluster.
