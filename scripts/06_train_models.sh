#!/usr/bin/env bash
# Table C1 step 7: train Dist-GBT and Dist-RF (full method = variant S5) for every seed; this includes
# partitioning, SMOTE, class weights, Platt calibration and scoring of the calibration and test splits.
# WARNING: with --executor streaming one boosting round = `depth` MapReduce jobs (~3,500 jobs per 500-tree seed).
set -euo pipefail
source "$(dirname "$0")/env.sh"
$HFDS run --dataset "$DATASET" --model gbt --variant S5 --name Dist-GBT --seeds "$SEEDS" --executor streaming
$HFDS run --dataset "$DATASET" --model rf  --variant S5 --name Dist-RF  --seeds "$SEEDS"
