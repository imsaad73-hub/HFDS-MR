#!/usr/bin/env bash
# Shared settings -- edit here, every other script sources this file.
export HFDS_HOME="${HFDS_HOME:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
export HADOOP_HOME="${HADOOP_HOME:-/opt/hadoop}"          # Hadoop 3.3.4
export HBASE_HOME="${HBASE_HOME:-/opt/hbase}"              # HBase 2.5.6
export PATH="$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$HBASE_HOME/bin:$PATH"
export DATA_DIR="${DATA_DIR:-$HOME/hfds_data}"             # local download directory
export WORK="${WORK:-$HFDS_HOME/work}"                     # local results / run metadata
export BACKEND="${BACKEND:-hadoop}"                        # hadoop | local
export K="${K:-32}"                                        # training partitions (paper: 32)
export R_TASKS="${R_TASKS:-32}"                            # reduce tasks of shuffle jobs
export SEEDS="${SEEDS:-1-30}"                              # R = 30 independent runs
export DATASET="${DATASET:-paysim}"                        # paysim | ieee
export OMP_NUM_THREADS=1
HFDS="python3 $HFDS_HOME/orchestrator/hfds.py --backend $BACKEND --work $WORK --partitions $K --reduces $R_TASKS"
export HFDS
if [ "$DATASET" = paysim ]; then export SPLIT_MODE=paper; else export SPLIT_MODE=quantile; fi
