#!/bin/bash

matdb_log=hdfs_monitor_matdb_log.txt
rm $matdb_log
source /local/home/rbadmin_app2/anaconda3/etc/profile.d/conda.sh
conda activate base

start_time="$(date)"
echo "Started MATDB HDFS monitoring at $start_time" >> $matdb_log

python main_hdfs_monitoring.py  --pipeline matdb

end_time="$(date)"
echo "Ended MATDB HDFS monitoring at $end_time" >> $matdb_log
