#!/bin/bash
merger_log=merger_log.txt
rm $merger_log

source /opt/cloudera/parcels/bdps_anaconda-2020.03.13-111534/etc/profile.d/conda.sh
conda activate pyodbc_test

for pipeline in mes smt mws
do
   start_time="$(date)"
   echo "Started $pipeline Merger Logger script at $start_time" >> $merger_log
   python /home/dte1nh3/merger_logs/pipeline_merger_monitoring/spark_merger_logs.py  --pipeline $pipeline
   end_time="$(date)"
   echo "Ended $pipeline Merger Logger script  at $end_time" >> $merger_log

   rm sample.txt
done
