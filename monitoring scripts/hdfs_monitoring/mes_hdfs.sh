#!/bin/bash
mes_log=hdfs_monitor_mes_log.txt
rm $mes_log
source /opt/Anaconda/anaconda3/etc/profile.d/conda.sh
conda activate py37


start_time="$(date)"
echo "Started MES HDFS monitoring at $start_time" >> $mes_log

python hdfs_monitoring.py  --pipeline mes

end_time="$(date)"
echo "Ended SMT HDFS monitoring at $end_time" >> $mes_log
