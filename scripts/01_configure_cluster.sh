#!/usr/bin/env bash
# Run on the MANAGEMENT node.  Table C1 step 2 (Table C2 values).  Usage: NAMENODE_HOST=mgmt01 ./01_configure_cluster.sh
set -euo pipefail
source "$(dirname "$0")/env.sh"
: "${NAMENODE_HOST:?set NAMENODE_HOST to the management node host name}"
CONF=$HADOOP_HOME/etc/hadoop
for f in core-site hdfs-site yarn-site mapred-site capacity-scheduler; do
  sed "s/NAMENODE_HOST/$NAMENODE_HOST/g" "$HFDS_HOME/conf/$f.xml" > "$CONF/$f.xml"
done
cp "$HFDS_HOME/conf/workers" "$CONF/workers"
cat "$HFDS_HOME/conf/hadoop-env.sh.snippet" >> "$CONF/hadoop-env.sh"
sed "s/NAMENODE_HOST/$NAMENODE_HOST/g" "$HFDS_HOME/conf/hbase-site.xml" > "$HBASE_HOME/conf/hbase-site.xml"
cp "$HFDS_HOME/conf/workers" "$HBASE_HOME/conf/regionservers"
# copy the configuration to all workers
for w in $(cat "$CONF/workers"); do
  rsync -a "$CONF/" "$w:$CONF/"; rsync -a "$HBASE_HOME/conf/" "$w:$HBASE_HOME/conf/"
done
# first start only: format the NameNode, then start HDFS and YARN
hdfs namenode -format -force
start-dfs.sh; start-yarn.sh
echo "--- verification (expect 8 live DataNodes, 8 RUNNING NodeManagers, queues default+fraud) ---"
hdfs dfsadmin -report | grep -E "Live datanodes|Configured Capacity"
yarn node -list
mapred queue -list
