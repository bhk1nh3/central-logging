
#!/bin/bash

merger_log=elastic_hadoop.txt
rm $merger_log

source /opt/Anaconda/anaconda3/etc/profile.d/conda.sh
conda activate py37


start_time="$(date)"
echo "Started $cluster ElasticHadoop Logger script at $start_time" >> $merger_log
python elastic_hadoop_etl.py

end_time="$(date)"
echo "Ended $cluster ElasticHadoop Logger script  at $end_time" >> $merger_log

