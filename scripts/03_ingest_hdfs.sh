#!/usr/bin/env bash
# Table C1 step 4: create the HDFS layout, upload the raw files, verify block health.
set -euo pipefail
source "$(dirname "$0")/env.sh"
if [ "$BACKEND" = hadoop ]; then
  hdfs dfs -mkdir -p /hfds/raw /hfds/stage /hfds/model /hfds/scores /hfds/tmp
fi
$HFDS ingest --dataset paysim --file "$DATA_DIR/paysim/paysim.csv"
$HFDS ingest --dataset ieee --file "$DATA_DIR/ieee/train_transaction.csv" --identity "$DATA_DIR/ieee/train_identity.csv"
if [ "$BACKEND" = hadoop ]; then
  hdfs fsck /hfds/raw -files -blocks | tail -15          # expect: Status HEALTHY, replication 3
  # Layer 3 entity-risk table (HBase).  NOT exercised by the authors' test environment -- see IMPLEMENTATION_GUIDE.md.
  echo "create 'entity_risk','f'" | hbase shell -n || echo "HBase table creation skipped/failed (HBase optional for the batch pipeline)"
fi
