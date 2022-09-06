#!/bin/bash

mes_log=hdfs_monitor_mes_log.txt
rm $mes_log
source /local/home/rbadmin_app2/anaconda3/etc/profile.d/conda.sh
conda activate base

start_time="$(date)"
echo "Started MES HDFS monitoring at $start_time" >> $mes_log

python main_hdfs_monitoring.py  --pipeline mes

end_time="$(date)"
echo "Ended SMT HDFS monitoring at $end_time" >> $mes_log
