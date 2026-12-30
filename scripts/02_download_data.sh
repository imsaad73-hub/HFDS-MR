#!/usr/bin/env bash
# Table C1 step 3.  Requires a Kaggle API token (~/.kaggle/kaggle.json) and, for IEEE-CIS, acceptance of the competition rules on kaggle.com.
set -euo pipefail
source "$(dirname "$0")/env.sh"
mkdir -p "$DATA_DIR/paysim" "$DATA_DIR/ieee"; cd "$DATA_DIR"
kaggle datasets download -d ealaxi/paysim1 -p paysim --unzip
kaggle competitions download -c ieee-fraud-detection -p ieee && (cd ieee && unzip -o ieee-fraud-detection.zip)
mv paysim/*.csv paysim/paysim.csv 2>/dev/null || true
# integrity checks against the sizes stated in the paper (rows excluding the header)
n1=$(($(wc -l < paysim/paysim.csv) - 1));                     echo "PaySim rows: $n1 (expected 6362620)"
n2=$(($(wc -l < ieee/train_transaction.csv) - 1));            echo "IEEE-CIS train_transaction rows: $n2 (expected 590540)"
[ "$n1" = 6362620 ] && [ "$n2" = 590540 ] || { echo "ROW COUNT MISMATCH"; exit 1; }
