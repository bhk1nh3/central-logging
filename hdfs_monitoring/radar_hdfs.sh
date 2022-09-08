#!/bin/bash

radar_log=hdfs_monitor_radar_log.txt
rm $radar_log
source /local/home/rbadmin_app2/anaconda3/etc/profile.d/conda.sh
conda activate base

start_time="$(date)"
echo "Started RADAR HDFS monitoring at $start_time" >> $radar_log

python radar_sep_path_hdfs_monitoring.py

end_time="$(date)"
echo "Ended RADAR HDFS monitoring at $end_time" >> $radar_log
