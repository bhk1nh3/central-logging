#!/bin/bash

merger_log=smt_merger_log.txt
rm $merger_log
source /local/home/rbadmin_app2/anaconda3/etc/profile.d/conda.sh
conda activate base
for cluster in HtvP CljP AnP JuP Nh3P BrgP MoP SzhP1 SzP
do
   start_time="$(date)"
   echo "Started $cluster SMT Merger Logger script at $start_time" >> $merger_log
   python /local/home/rbadmin_app2/smt_merger_logs/spark_merger_job_logs.py --cluster $cluster

   end_time="$(date)"
   echo "Ended $cluster SMT Merger Logger script  at $end_time" >> $merger_log

   rm sample.txt
done
