#!/bin/bash

smt_log=hdfs_monitor_smt_log.txt
rm $smt_log
source /local/home/rbadmin_app2/anaconda3/etc/profile.d/conda.sh
conda activate base

start_time="$(date)"
echo "Started SMT HDFS monitoring at $start_time" >> $smt_log

python main_hdfs_monitoring.py --pipeline smt

end_time="$(date)"
echo "Ended SMT HDFS monitoring at $end_time" >> $smt_log
