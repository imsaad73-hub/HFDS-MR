#!/usr/bin/env bash
# End-to-end test on ONE machine, no Hadoop: the local back-end emulates Hadoop Streaming (same mappers/reducers/combiners,
# same sort + partition semantics).  Uses a SYNTHETIC PaySim-schema file: results are meaningless for science; the test only
# proves that the code path ingest -> features -> split -> train -> calibrate -> score -> evaluate runs and is self-consistent.
set -euo pipefail
HERE="$(cd "$(dirname "$0")/.." && pwd)"; W="${1:-/tmp/hfds_smoke}"; export OMP_NUM_THREADS=1
rm -rf "$W"; mkdir -p "$W"
H="python3 $HERE/orchestrator/hfds.py --backend local --work $W/work --partitions 4 --reduces 4"
python3 "$HERE/tests/make_synthetic_paysim.py" --out "$W/synthetic_paysim.csv" --rows 20000
python3 "$HERE/tests/test_partition_keys.py"
python3 "$HERE/tests/test_smote_columns.py"
$H ingest   --dataset paysim --file "$W/synthetic_paysim.csv"
$H features --dataset paysim
python3 "$HERE/tests/test_window_causality.py" "$W/work/hdfs/hfds/stage/paysim/feat"
$H split    --dataset paysim --featset feat --split-mode quantile
$H split    --dataset paysim --featset enc  --split-mode quantile
COMMON="--dataset paysim --seeds 1-2 --trees 40 --depth 4 --lr 0.3 --sample-pct 100 --executor direct"
$H run $COMMON --model gbt --variant S0 --name S0
$H run $COMMON --model gbt --variant S5 --name S5
$H run --dataset paysim --seeds 1 --trees 5 --depth 3 --lr 0.3 --sample-pct 100 --model gbt --variant S5 --name S5-streaming --executor streaming
$H run --dataset paysim --seeds 1-2 --trees 20 --sample-pct 100 --model rf --variant S5 --name RF5
# the MapReduce (streaming) executor and the in-memory executor must give identical scores
$H run --dataset paysim --seeds 1 --trees 5 --depth 3 --lr 0.3 --sample-pct 100 --model gbt --variant S5 --name S5-direct --executor direct
diff <(cat $W/work/hdfs/hfds/scores/paysim/S5-streaming/seed1/test/part-* | sort) \
     <(cat $W/work/hdfs/hfds/scores/paysim/S5-direct/seed1/test/part-*   | sort) && echo "streaming == direct: IDENTICAL"
$H baselines --dataset paysim --methods sn-rf,lr --seeds 1-2 --trees 30
$H baselines --dataset paysim --methods iso --seeds 1-2 --trees 30
if python3 -c "import lightgbm" 2>/dev/null; then
  $H baselines --dataset paysim --methods sn-lightgbm --seeds 1-2 --trees 30 --platt 1 --suffix=-platt
  $H run --dataset paysim --seeds 1-2 --trees 40 --depth 4 --lr 0.3 --sample-pct 100 --model lgbm --variant S5 --name SN-LGBM-F
  EXTRA=,sn-lightgbm-platt,SN-LGBM-F
else EXTRA=""; fi
$H evaluate  --dataset paysim --methods S0,S5,RF5,sn-rf,lr,iso$EXTRA --reference S5 --seeds 1-2
python3 "$HERE/evaluation/inspect_calibration.py" --work "$W/work" --dataset paysim --method S5 --seeds 1-2

# ---- IEEE-CIS schema (two files: transaction + identity, joined on TransactionID in Job 1) ----
mkdir -p "$W/synth_ieee"; python3 "$HERE/tests/make_synthetic_ieee.py" --outdir "$W/synth_ieee"
HI="python3 $HERE/orchestrator/hfds.py --backend local --work $W/work_ieee --partitions 4 --reduces 4"
$HI ingest   --dataset ieee --file "$W/synth_ieee/train_transaction.csv" --identity "$W/synth_ieee/train_identity.csv"
$HI features --dataset ieee
$HI split    --dataset ieee --featset feat --split-mode quantile
$HI split    --dataset ieee --featset enc  --split-mode quantile
$HI run --dataset ieee --seeds 1 --trees 10 --depth 3 --lr 0.3 --sample-pct 100 --model gbt --variant S5 --name S5 --executor direct
echo "IEEE-CIS path OK"
echo "SMOKE TEST PASSED -> $W/work/results/paysim/summary_metrics.md"
