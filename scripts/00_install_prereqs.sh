#!/usr/bin/env bash
# Run on EVERY host (management node + 8 workers).  Table C1 step 1.  Not executed in the authors' sandbox (no cluster there).
set -euo pipefail
sudo apt-get update
sudo apt-get install -y openjdk-11-jdk ssh pdsh python3 python3-pip rsync curl
# Python packages needed by the streaming tasks on the WORKERS (SMOTE, random forest, histograms)
sudo python3 -m pip install "numpy>=1.24" "scikit-learn>=1.3"
# Python packages needed on the DRIVER (orchestrator, evaluation, single-node baselines)
python3 -m pip install --user pandas scipy matplotlib kaggle xgboost lightgbm
HV=3.3.4; BV=2.5.6
[ -d /opt/hadoop ] || { curl -fL "https://archive.apache.org/dist/hadoop/common/hadoop-$HV/hadoop-$HV.tar.gz" | sudo tar xz -C /opt && sudo ln -s /opt/hadoop-$HV /opt/hadoop; }
[ -d /opt/hbase ]  || { curl -fL "https://archive.apache.org/dist/hbase/$BV/hbase-$BV-bin.tar.gz" | sudo tar xz -C /opt && sudo ln -s /opt/hbase-$BV /opt/hbase; }
echo "Next: set up passwordless SSH from the management node to every worker (ssh-keygen; ssh-copy-id workerN)."
java -version
