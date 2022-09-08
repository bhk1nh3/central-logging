#!/bin/bash

webscada_log=hdfs_monitor_webscada_log.txt
rm $webscada_log
source /local/home/rbadmin_app2/anaconda3/etc/profile.d/conda.sh
conda activate base

start_time="$(date)"
echo "Started WEBSCADA HDFS monitoring at $start_time" >> $webscada_log

python path_db_hdfs_monitoring.py  --pipeline webscada

end_time="$(date)"
echo "Ended WEBSCADA  HDFS monitoring at $end_time" >> $webscada_log
