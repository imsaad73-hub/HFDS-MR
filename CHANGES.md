# Changes

## v1.1.0 (2026-12-30): bug fixes and the evaluation needed by the PeerJ CS revision

### Bugs fixed
1. **SMOTE copied large numeric columns instead of interpolating them** (`mapreduce/job4_smote_mapper.py`).
   Hashed categories are stored as 1,000,000 + crc32 mod 65,536, and a column was treated as categorical if *any* value
   was >= 1,000,000. PaySim amounts and balances (and 24 h / 7 d window sums) often exceed that value, so those columns
   were copied from a parent row instead of interpolated, which made synthetic frauds near-duplicates in exactly the most
   informative features. A column is now categorical only if every non-missing value in the partition is an integer
   inside the hash range. Regression test: `tests/test_smote_columns.py` (fails on v1.0, passes now).
   Effect on the synthetic smoke test: RF5 PR-AUC 0.584 -> 0.518, S5 F1 0.492 -> 0.496 (synthetic numbers, not paper results).
   **All runs that used SMOTE (S3, S4, S5, Dist-GBT, Dist-RF) must be re-run.**
2. **Ablation results overwrote the main results** (`orchestrator/hfds.py`, scripts 07-09). `evaluate` always wrote to
   `results/<dataset>/`; `run_all.sh` ran step 9 after step 8, so the ablation table replaced the main table. New option
   `--tag` (step 9 writes `results/<dataset>_ablation/`, step 7 `results/<dataset>_calib_<method>/`).
3. **`common.fmt()` crashed on infinite values** (a raw cell "inf" -> OverflowError in Job 2). Non-finite values are now
   written as the missing code -1.
4. **Platt calibration failed obscurely when the calibration split had one class**; it now stops with a clear message.
5. **Dist-RF silently lost trees** when a partition had only one class; the loss is now reported as Hadoop counters
   (`rf_partitions_skipped_one_class`, `rf_trees_lost`).

### Missing pieces added (the manuscript reports them, v1.0 could not produce them)
6. **Isolation Forest baseline** (`--methods iso`, contamination = training fraud rate, scores rescaled with the training
   min/max only).
7. **SN-LGBM+F same-features control** (`hfds.py run --model lgbm --name SN-LGBM-F`): LightGBM on one machine, trained on
   exactly the stratified, SMOTE-augmented partitions Dist-GBT uses, with the class weights of Eq. 9, Platt calibration on
   the calibration split, same seeds, same score format.
8. **Calibration metrics on the untouched test split** (`evaluation/evaluate.py`): `Brier_raw` (uncalibrated score),
   `Brier` (reported probability), test fraud rate rho, `B_ref` = rho(1 - rho), `BSS` and `BSS_raw` = 1 - Brier/B_ref.
9. **Rank-biserial correlation** `r_rb` next to every Mann-Whitney U test (the effect size that matches the test);
   Cohen's d is still written for comparison.
10. **Optional Platt calibration for single-node baselines** (`baselines --platt 1 --suffix=-platt`).
11. **`evaluation/make_paper_tables.py`**: writes `work/paper_numbers.md` with the exact cells of Tables 3, 4, 5 and 7,
    the abstract numbers and the ESCALATE shares of Section 5.5, and decides outcome A/B of the SN-LGBM+F comparison from
    the Bonferroni-corrected test.
12. **Sign convention of Platt parameters made explicit**: `calibrator.json` stores Platt's (A, B) with
    r = 1/(1+exp(A s + B)) and the paper's (A*, B*) = (-A, -B) with r = sigma(A* s + B*); `inspect_calibration.py`
    prints both.

### Not changed, worth knowing
* With `--executor streaming`, every level job recomputes the margins of all finished trees, so the cost grows with the
  square of the number of trees. Correct, but slow for 500 trees; `--executor direct` gives identical scores.
* Hashed categories are split as ordinal values by the trees (common practice, documented in the guide).
* Nothing here was run on a real Hadoop/YARN/HDFS/HBase cluster or on the full PaySim / IEEE-CIS data.
