#!/bin/bash

vcu_log=hdfs_monitor_vcu_log.txt
rm $vcu_log
source /local/home/rbadmin_app2/anaconda3/etc/profile.d/conda.sh
conda activate base

start_time="$(date)"
echo "Started VCU  HDFS monitoring at $start_time" >> $vcu_log

python main_hdfs_monitoring.py  --pipeline vcu

end_time="$(date)"
echo "Ended VCU HDFS monitoring at $end_time" >> $vcu_log

