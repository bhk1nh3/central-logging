#!/bin/bash

echo $1
PLANT=$1
spark3-submit --master yarn \
        --deploy-mode cluster \
        --name "single_pin_insertion_batch.main" \
        --driver-memory 6G \
        --driver-cores 4 \
        --num-executors 5 \
        --executor-cores 6 \
        --executor-memory 6G \
        --conf spark.sql.shuffle.partitions=5 \
        pyspark_mes_dp_spi_batch.py $PLANT
