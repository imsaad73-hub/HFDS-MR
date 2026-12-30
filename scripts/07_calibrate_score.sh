#!/usr/bin/env bash
# Table C1 step 8: inspect calibration and the risk bands produced by the scoring jobs of step 7
# (Platt A,B fitted on the calibration split only; bands PASS/ALERT/CASE/ESCALATE at tau = 0.30/0.60/0.85).
set -euo pipefail
source "$(dirname "$0")/env.sh"
for m in Dist-GBT Dist-RF; do
  $HFDS evaluate --dataset "$DATASET" --methods "$m" --seeds "$SEEDS" --tag=_calib_$m >/dev/null   # fetches the score files to $WORK/scores
  echo "== $m"; python3 "$HFDS_HOME/evaluation/inspect_calibration.py" --work "$WORK" --dataset "$DATASET" --method "$m" --seeds "$SEEDS"
done
