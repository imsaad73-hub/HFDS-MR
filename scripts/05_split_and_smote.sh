#!/usr/bin/env bash
# Table C1 step 6: temporal split (train/calibration/test).  Partitioning (random vs stratified) and SMOTE (Job 4)
# are executed lazily by the training step because they depend on the variant and the seed.
set -euo pipefail
source "$(dirname "$0")/env.sh"
$HFDS split --dataset "$DATASET" --split-mode "$SPLIT_MODE"
