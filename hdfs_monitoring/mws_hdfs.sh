#!/bin/bash

mws_log=hdfs_monitor_mws_log.txt
rm $mws_log
source /local/home/rbadmin_app2/anaconda3/etc/profile.d/conda.sh
conda activate base

start_time="$(date)"
echo "Started MWS HDFS monitoring at $start_time" >> $mws_log

python mws_path_db_hdfs_monitoring.py  --pipeline mws

end_time="$(date)"
echo "Ended MWS HDFS monitoring at $end_time" >> $mws_log
