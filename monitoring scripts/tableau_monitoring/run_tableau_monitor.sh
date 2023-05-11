#!/bin/bash

tableau_log=tableau_log.txt
rm $clusterlog
source /opt/Anaconda/anaconda3/etc/profile.d/conda.sh
conda activate py37


start_time="$(date)"
echo "Started Tableau View Count monitoring at $start_time" >> $tableau_log
python tableau_view_count.py

end_time="$(date)"
echo "Ended Tableau View Count  monitoring at $end_time" >> $tableau_log
