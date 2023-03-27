#!/bin/bash
clusterlog=index_script.txt
rm $clusterlog
source /opt/Anaconda/anaconda3/etc/profile.d/conda.sh
conda activate py37


start_time="$(date)"
echo "Started index management report script at $start_time" >> $clusterlog

python index_storage_report.py

end_time="$(date)"
echo "Ended index management report script at $end_time" >> $clusterlog
