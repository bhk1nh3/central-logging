#!/bin/bash
clusterlog=cluster_log.txt
rm $clusterlog
source /opt/cloudera/parcels/bdps_anaconda-2020.03.13-111534/etc/profile.d/conda.sh
conda activate py37


start_time="$(date)"
echo "Started cluster health check monitoring at $start_time" >> $clusterlog

python cluster_healthcheck.py

end_time="$(date)"
echo "Ended SMT cluster health check monitoringv at $end_time" >> $clusterlog
