merger_log=smt_merger_log.txt
rm $merger_log

source /opt/cloudera/parcels/bdps_anaconda-2020.03.13-111534/etc/profile.d/conda.sh
conda activate pyodbc_test

for cluster in AnP BrgP CljP HtvP JuP MoP Nh3P PgP1 RtP2 SzhP1 SzP
do
   start_time="$(date)"
   echo "Started $cluster SMT Merger Logger script at $start_time" >> $merger_log
   python /home/dte1nh3/merger_logs/smt_spark_merger_logs.py  --cluster $cluster

   end_time="$(date)"
   echo "Ended $cluster SMT Merger Logger script  at $end_time" >> $merger_log

   rm sample.txt
done
