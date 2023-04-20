merger_log=merger_log.txt
rm $merger_log

source /opt/cloudera/parcels/bdps_anaconda-2020.03.13-111534/etc/profile.d/conda.sh
conda activate pyodbc_test

for cluster in Si01
do
   start_time="$(date)"
   echo "Started $cluster image pipeline Merger Logger script at $start_time" >> $merger_log
   python /home/dte1nh3/merger_logs/image_pipeline.py  --cluster $cluster

   end_time="$(date)"
   echo "Ended $cluster image pipeline Merger Logger script  at $end_time" >> $merger_log

done
