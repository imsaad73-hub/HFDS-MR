#!/usr/bin/env bash
# Whole pipeline on a configured cluster:  DATASET=paysim ./run_all.sh   (then DATASET=ieee ./run_all.sh)
set -euo pipefail
cd "$(dirname "$0")"
for s in 03_ingest_hdfs 04_run_feature_pipeline 05_split_and_smote 06_train_models 07_calibrate_score 08_evaluate 09_ablation; do
  echo "################ $s"; ./$s.sh
done
