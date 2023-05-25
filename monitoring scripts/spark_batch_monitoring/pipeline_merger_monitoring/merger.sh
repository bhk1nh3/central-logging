#!/bin/bash

merger_log=merger_log.txt
rm $merger_log
source /opt/Anaconda/anaconda3/etc/profile.d/conda.sh
conda activate py37

for pipeline in mes smt mws
do
   start_time="$(date)"
   echo "Started $pipeline Merger Logger script at $start_time" >> $merger_log

   python spark_merger_logs.py  --pipeline $pipeline

   end_time="$(date)"
   echo "Ended $pipeline Merger Logger script  at $end_time" >> $merger_log

done
