# Local smoke-test output (synthetic data)

Produced by `scripts/local_smoke_test.sh` on one machine with the **local back-end** (it emulates Hadoop Streaming: same mappers,
combiners and reducers, same sort/partition semantics). Input = small SYNTHETIC files in the PaySim schema (20,000 rows) and the IEEE-CIS
schema (8,000 rows). **The metric values below are NOT results of the paper**; the synthetic data only prove that the code path runs
and is self-consistent. No Hadoop/YARN/HDFS/HBase cluster was used. Re-run after the fixes listed in `CHANGES.md` (v1.1.0).

## Checks that passed

| Check | Observed |
|---|---|
| Partition key table (key r -> reducer r under `Text.hashCode() mod K`) | OK for K = 2, 4, 8, 16, 32, 64 |
| SMOTE column handling (`tests/test_smote_columns.py`) | 23 synthetic rows, minority share 0.1017; 100% of values >= 1,000,000 interpolated; categorical columns copied |
| Job 1 counters (PaySim synthetic, 15 injected duplicate rows) | skipped_rows = 1 (header), duplicates_collapsed = 15 |
| Job 1 identity join (IEEE synthetic) | identity columns joined; blank cells preserved; duplicates_collapsed = 0 |
| Causality of window features vs. an independent pandas brute force | 9,156 (entity, transaction, window) triples, 0 mismatches |
| Chronological split (quantile mode) | train0 13,996 / calib 1,996 / test 4,008 |
| Streaming (MapReduce) executor vs. in-memory executor, same seed | test scores IDENTICAL |
| End of run | `SMOKE TEST PASSED`, `IEEE-CIS path OK` |

## Calibration and bands (synthetic, variant S5, 2 seeds)

Platt form r = 1/(1+exp(A s + B)): A = -0.7107 +- 0.0047, B = 2.6674 +- 0.0185.
Paper form r = sigma(A* s + B*): A* = 0.7107, B* = -2.6674 (A* = -A, B* = -B). Finite for every seed.

| band | transactions | share | frauds | fraud rate |
|---|---|---|---|---|
| PASS | 7,937 | 99.014% | 40 | 0.0050 |
| ALERT | 44 | 0.549% | 20 | 0.4545 |
| CASE | 30 | 0.374% | 23 | 0.7667 |
| ESCALATE | 5 | 0.062% | 5 | 1.0000 |

## Tables written by `evaluate` (synthetic; they show the format only)

| method | R | PR_AUC | ROC_AUC | F1 | MCC | Brier | Recall@1%FPR |
|---|---|---|---|---|---|---|---|
| S0 | 2 | 0.6787 [0.6724, 0.6850] | 0.9944 [0.9939, 0.9949] | 0.6156 [0.5714, 0.6598] | 0.6160 [0.5734, 0.6586] | 0.0058 [0.0057, 0.0059] | 0.8409 [0.7955, 0.8864] |
| S5 | 2 | 0.6748 [0.6712, 0.6784] | 0.9936 [0.9931, 0.9941] | 0.4959 [0.4688, 0.5231] | 0.5292 [0.5023, 0.5562] | 0.0061 [0.0060, 0.0062] | 0.8295 [0.8182, 0.8409] |
| RF5 | 2 | 0.5183 [0.5015, 0.5352] | 0.9639 [0.9588, 0.9690] | 0.4740 [0.4262, 0.5217] | 0.4944 [0.4721, 0.5167] | 0.0079 [0.0077, 0.0081] | 0.6023 [0.5455, 0.6591] |
| sn-rf | 2 | 0.5511 [0.5356, 0.5665] | 0.9862 [0.9860, 0.9863] | 0.4346 [0.4000, 0.4691] | 0.4445 [0.4235, 0.4655] | 0.0100 [0.0098, 0.0102] | 0.6364 [0.5909, 0.6818] |
| lr | 2 | 0.5551 [0.5551, 0.5551] | 0.9752 [0.9752, 0.9752] | 0.3871 [0.3871, 0.3871] | 0.4227 [0.4227, 0.4227] | 0.0579 [0.0579, 0.0579] | 0.6591 [0.6591, 0.6591] |
| iso | 2 | 0.0260 [0.0255, 0.0265] | 0.6976 [0.6926, 0.7026] | 0.0697 [0.0670, 0.0725] | 0.0695 [0.0625, 0.0764] | 0.0367 [0.0306, 0.0428] | 0.0114 [0.0000, 0.0227] |
| sn-lightgbm-platt | 2 | 0.6322 [0.6252, 0.6393] | 0.9814 [0.9708, 0.9920] | 0.5909 [0.5581, 0.6237] | 0.5868 [0.5535, 0.6202] | 0.0063 [0.0060, 0.0065] | 0.8068 [0.7955, 0.8182] |
| SN-LGBM-F | 2 | 0.6645 [0.6513, 0.6777] | 0.9944 [0.9940, 0.9949] | 0.5556 [0.4444, 0.6667] | 0.5723 [0.4808, 0.6637] | 0.0057 [0.0056, 0.0059] | 0.8977 [0.8864, 0.9091] |

**Calibration on the test split** (Brier_raw = uncalibrated score, Brier = reported probability, B_ref = rho(1-rho), BSS = 1 - Brier/B_ref)

| method | fraud_rate | B_ref | Brier_raw | Brier | BSS_raw | BSS |
|---|---|---|---|---|---|---|
| S0 | 0.01098 | 0.01086 | 0.00579 | 0.00579 | 0.46633 | 0.46633 |
| S5 | 0.01098 | 0.01086 | 0.00990 | 0.00608 | 0.08808 | 0.44043 |
| RF5 | 0.01098 | 0.01086 | 0.01250 | 0.00790 | -0.15173 | 0.27272 |
| sn-rf | 0.01098 | 0.01086 | 0.01000 | 0.01000 | 0.07900 | 0.07900 |
| lr | 0.01098 | 0.01086 | 0.05794 | 0.05794 | -4.33605 | -4.33605 |
| iso | 0.01098 | 0.01086 | 0.03670 | 0.03670 | -2.38050 | -2.38050 |
| sn-lightgbm-platt | 0.01098 | 0.01086 | 0.00836 | 0.00627 | 0.22957 | 0.42246 |
| SN-LGBM-F | 0.01098 | 0.01086 | 0.00842 | 0.00572 | 0.22437 | 0.47358 |

S0/S5 = Dist-GBT ablation variants, RF5 = Dist-RF (S5), SN-LGBM-F = same-features control, `*-platt` = baseline with Platt calibration.
`sn-xgboost` was not run in the smoke test (xgboost is used only by step 9 on the cluster driver).
