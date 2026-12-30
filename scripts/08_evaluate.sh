#!/usr/bin/env bash
# Table C1 step 9: single-node baselines + metrics, bootstrap CIs, Mann-Whitney U (Bonferroni), Cohen's d.
set -euo pipefail
source "$(dirname "$0")/env.sh"
$HFDS baselines --dataset "$DATASET" --methods sn-xgboost,sn-lightgbm,sn-rf,lr --seeds "$SEEDS"
$HFDS baselines --dataset "$DATASET" --methods iso --seeds "$SEEDS"
# Same-features control SN-LGBM+F (paper Section 4.3): LightGBM on ONE machine, trained on exactly the partitions Dist-GBT
# sees (stratified, SMOTE 10 %), with the class weights of Eq. 9, Platt calibration on the calibration split, same seeds.
$HFDS run --dataset "$DATASET" --model lgbm --variant S5 --name SN-LGBM-F --seeds "$SEEDS"
# Platt-calibrated SN-LightGBM (for the "Brier (Platt)" column of Table 5)
$HFDS baselines --dataset "$DATASET" --methods sn-lightgbm,sn-rf --seeds "$SEEDS" --platt 1 --suffix=-platt
$HFDS evaluate  --dataset "$DATASET" --methods Dist-GBT,Dist-RF,SN-LGBM-F,sn-lightgbm,sn-xgboost,sn-rf,lr,iso,sn-lightgbm-platt,sn-rf-platt \
                --reference Dist-GBT --seeds "$SEEDS"
python3 "$HFDS_HOME/evaluation/make_paper_tables.py" --work "$WORK"
echo "Results: $WORK/results/$DATASET/{per_seed_metrics,summary_metrics,significance_tests}.csv, summary_metrics.md; manuscript cells: $WORK/paper_numbers.md (run for both datasets, then 09_ablation.sh)"
