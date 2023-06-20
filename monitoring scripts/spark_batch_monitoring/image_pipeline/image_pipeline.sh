#!/bin/bash
merger_log=image_pipeline.txt
rm $merger_log
source /opt/Anaconda/anaconda3/etc/profile.d/conda.sh
conda activate py37

for cluster in Si01
do
   start_time="$(date)"
   echo "Started $cluster image pipeline  Logger script at $start_time" >> $merger_log

   python image_pipeline.py  --cluster $cluster

   end_time="$(date)"
   echo "Ended $cluster image pipeline  Logger script  at $end_time" >> $merger_log
done
