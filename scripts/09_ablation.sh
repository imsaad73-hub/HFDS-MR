#!/usr/bin/env bash
# Table C1 step 10 / Section 6.7: ablation ladder S0..S5 (each step adds one component).
set -euo pipefail
source "$(dirname "$0")/env.sh"
for v in S0 S1 S2 S3 S4 S5; do
  $HFDS run --dataset "$DATASET" --model gbt --variant $v --name "abl-$v" --seeds "$SEEDS" --executor streaming
done
$HFDS evaluate --dataset "$DATASET" --methods abl-S0,abl-S1,abl-S2,abl-S3,abl-S4,abl-S5 --reference abl-S5 --seeds "$SEEDS" --tag=_ablation
python3 "$HFDS_HOME/evaluation/make_paper_tables.py" --work "$WORK"
