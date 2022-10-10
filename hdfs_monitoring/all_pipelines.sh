#!/bin/bash

log=log_file.txt
rm $log
source /local/home/rbadmin_app2/anaconda3/etc/profile.d/conda.sh
conda activate base

for pipe in smt mws radar vcu webscada matdb
do
    start_time="$(date)"
    echo "Started MWS HDFS monitoring at $start_time" >> $log

    python main_hdfs_monitoring.py  --pipeline  $pipe

    end_time="$(date)"
    echo "Ended MWS HDFS monitoring at $end_time" >> $log

   rm sample.txt
done
