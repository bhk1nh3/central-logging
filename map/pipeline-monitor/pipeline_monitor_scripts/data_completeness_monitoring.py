"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import os
import yaml
from pyspark.sql import DataFrame, Window, functions as F
from datetime import datetime, timedelta
from logging_setup import setup_logging
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from delta.tables import DeltaTable
from functools import reduce
from concurrent.futures import ThreadPoolExecutor, as_completed
from pyspark.sql.utils import AnalysisException

logger = setup_logging()

def load_pipeline_config(filename: str = "plant_config.yml") -> dict:
    """
    Load the pipeline configuration from a YAML file.

    @param filename: Name of the YAML configuration file (default: 'plant_config.yml').
    @return: Dictionary containing the pipeline configuration.
    """
    parent_dir = os.path.dirname(os.getcwd())
    yaml_path = os.path.join(parent_dir, "config", filename)

    with open(yaml_path, "r") as f:
        config = yaml.safe_load(f)
    return config

def get_output_table_names(config: dict) -> list:
    """
    Build the fully qualified output table name using the catalog and config.

    @param config: Dictionary containing the configuration with 'OUTPUT_TABLE' key.
    @return: Fully qualified Delta table name as a string.
    """
    catalog = os.getenv("DATABRICKS_CATALOG_NAME")
    if catalog:
        logger.info(f"Catalog used from env: {catalog}")
    else:
        logger.error("DATABRICKS_CATALOG_NAME not set.")

    output_tables = [f"{catalog}.{config['AGGREGATED_OUTPUT_TABLE']}",f"{catalog}.{config['DETAILS_OUTPUT_TABLE']}"]

    return output_tables

def create_monitoring_tables(config,aggregated_output_table,details_output_table) -> None:
    """
    Create the Delta output table if it does not exist.

    @param config: Fully qualified name of the Delta table fetch from config.
    @aggregated_output_table: Fully qualified name of the Delta table fetch from config.
    @details_output_table: Fully qualified name of the Delta table fetch from config.
    """

    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {aggregated_output_table} (
        pipeline STRING COMMENT 'pipeline name',
        plant_name STRING COMMENT 'plant name',
        sap_plant_id STRING COMMENT 'SAP plant id',
		pipeline_process_date DATE COMMENT 'timestamp at which the processed record was written to the table',
        table_name STRING COMMENT 'table name',
        total_kafka_offsets_count INT COMMENT 'expected count of kafka offsets',
        missing_kafka_offsets_count INT COMMENT 'missing count of kafka offsets',
        completeness_percentage FLOAT COMMENT 'missing kafka offsets percentage'
    )
    USING DELTA
    PARTITIONED BY (pipeline,sap_plant_id,pipeline_process_date)
    COMMENT 'table contains aggregated for data completeness dashboard'
    """)

    logger.info(f"Monitoring table created or already exists: {aggregated_output_table}")

    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {details_output_table} (
        pipeline STRING COMMENT 'pipeline name',
        plant_name STRING COMMENT 'plant name',
        sap_plant_id STRING COMMENT 'SAP plant id',
		pipeline_process_date DATE COMMENT 'timestamp at which the processed record was written to the table',
        table_name STRING COMMENT 'table name',
        missing_kafka_offsets INT COMMENT 'missing kafka offsets on respective pipeline_process_date'
    )
    USING DELTA
    PARTITIONED BY (pipeline,sap_plant_id,pipeline_process_date)
    COMMENT 'table contains missing kafka offsets on the granularity of plant,pipeline and its tables'
    """)

    logger.info(f"Monitoring table created or already exists: {details_output_table}")

def kafka_offset_completeness(pipeline,input_table, plant_id_list, plant_id_column, process_pipeline_date, kafka_offset):
    """
    High-performance Kafka offset completeness calculator.
    Uses array-based missing offset detection (no window or joins).

    @param pipeline: Pipeline name
    @param input_table: Source table name
    @param plant_id_list: List of plant IDs to include
    @param plant_id_column: Column name for plant ID
    @param process_pipeline_date: Timestamp/date column for pipeline processing
    @param kafka_offset: Kafka offset column name

    @return: DataFrame with completeness metrics and missing offsets array
    """

    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.optimizer.dynamicPartitionPruning", "true")
    spark.conf.set("spark.sql.shuffle.partitions", 200)

    end_date = datetime.now().date() - timedelta(days=1)
    start_date = end_date - timedelta(days=2)

    # Select and filter data efficiently
    df = (
        spark.table(input_table)
        .select(
            F.col(plant_id_column).alias("sap_plant_id"),
            F.to_date(F.col(process_pipeline_date)).alias("pipeline_process_date"),
            F.col(kafka_offset).cast("int").alias("kafka_offset")
        )
        .filter(
            (F.col("sap_plant_id").isin(plant_id_list)) &
            (F.col("pipeline_process_date").between(F.lit(start_date), F.lit(end_date)))
        )
        .dropDuplicates(["sap_plant_id", "pipeline_process_date", "kafka_offset"])
    )

    merge_map = {
        "3020": "SZHP-WUJ",
        "8640": "SZHP-WUJ",
        "369V": "CEAP-JUP",
        "369W": "CEAP-JUP"
    }

    mapping_expr = F.create_map([F.lit(x) for kv in merge_map.items() for x in kv])

    # Conditional grouping logic
    if pipeline == "SMT":
        df = df.withColumn(
            "normalized_sap_plant_id",
            F.when(F.col("sap_plant_id").isin(*merge_map.keys()), mapping_expr[F.col("sap_plant_id")])
            .otherwise(F.col("sap_plant_id"))
        )
        group_col = "normalized_sap_plant_id"
    else:
        group_col = "sap_plant_id"

    # Group offsets per date and plant
    grouped_df = (
        df.groupBy(group_col, "pipeline_process_date")
        .agg(
            F.collect_set("kafka_offset").alias("offsets"),
            F.min("kafka_offset").alias("min_offset"),
            F.max("kafka_offset").alias("max_offset")
        )
        .withColumnRenamed(group_col, "sap_plant_id")
    )

    # Calculate missing offsets using array operations
    completeness_df = (
        grouped_df
        .withColumn("expected_offsets", F.expr("sequence(min_offset, max_offset)"))
        .withColumn("missing_offsets", F.array_except(F.col("expected_offsets"), F.col("offsets")))
        .withColumn("total_kafka_offsets_count", F.size(F.col("offsets")))
        .withColumn("missing_count", F.size(F.col("missing_offsets")))
        .withColumn(
            "completeness_percentage",
            F.when(
                (F.col("missing_count") + F.col("total_kafka_offsets_count")) == 0,
                F.lit(0)
            ).otherwise(
                F.round(100 -
                        (F.col("missing_count") * 100.0)/ (F.col("missing_count") + F.col("total_kafka_offsets_count")),
                        2
                        )
            )
        )
    )

    return completeness_df

def process_table(pipeline_name, input_table, plant_id_column, included_plants,
                  excluded_plants, process_pipeline_date, kafka_offset, plant_mapping_df) -> None:
    """
    Process a single table for Kafka offset completeness monitoring.
    @param pipeline_name: Name of the pipeline
    @param input_table: Name of the input table
    @param plant_id_column: Name of the plant ID column
    @param included_plants: List of plants to include
    @param excluded_plants: List of plants to exclude
    @param process_pipeline_date: Name of the pipeline processing date column
    @param kafka_offset: Name of the Kafka offset column
    @param plant_mapping_df: DataFrame containing plant mappings
    @return: Tuple of aggregated and detailed results DataFrames
    """

    completeness_df = kafka_offset_completeness(
        pipeline=pipeline_name,
        input_table=input_table,
        plant_id_list=included_plants,
        plant_id_column=plant_id_column,
        process_pipeline_date=process_pipeline_date,
        kafka_offset=kafka_offset
    )

    completeness_df.cache()

    agg_result_df = (
        completeness_df.join(F.broadcast(plant_mapping_df), "sap_plant_id", "inner")
        .filter(~F.col("plant_name").isin(excluded_plants))
        .select(
            F.lit(pipeline_name).alias("pipeline"),
            "plant_name",
            "sap_plant_id",
            F.lit(input_table).alias("table_name"),
            "pipeline_process_date",
            "total_kafka_offsets_count",
            F.col("missing_count").alias("missing_kafka_offsets_count"),
            "completeness_percentage"
        )
    )

    detail_result_df = (
        completeness_df
        .withColumn("missing_kafka_offsets", F.explode_outer("missing_offsets"))
        .join(F.broadcast(plant_mapping_df), "sap_plant_id", "inner")
        .filter(~F.col("plant_name").isin(excluded_plants))
        .select(
            F.lit(pipeline_name).alias("pipeline"),
            "plant_name",
            "sap_plant_id",
            F.lit(input_table).alias("table_name"),
            "pipeline_process_date",
            "missing_kafka_offsets"
        )
    )

    return agg_result_df, detail_result_df

def process_pipeline_monitoring_data(config: dict):
    plants = config["plants"]
    plant_mapping_data = [(p["sap_plant_id"], name) for name, p in plants.items()]
    plant_mapping_df = spark.createDataFrame(plant_mapping_data, ["sap_plant_id", "plant_name"]).cache()

    all_agg_results, all_detail_results = [], []

    def job_for_table(pipeline_name, table_info, pipeline_info):
        input_table = table_info["name"]
        logger.warning(f"Skipping table in pipeline '{pipeline_name}' due to missing 'name': {table_info}")
        excluded_plants = set(table_info.get("exclude_plants", []))
        included_plants = [p["sap_plant_id"] for name, p in plants.items() if name not in excluded_plants]
        if not included_plants:
            return None, None

        plant_id_column = pipeline_info.get("plant_id_column", "sap_plant_id")
        process_pipeline_date = pipeline_info.get("pipeline_process_timestamp_column")
        kafka_offset = pipeline_info.get("kafka_offset_column")

        completeness_df = kafka_offset_completeness(
            pipeline=pipeline_name,
            input_table=input_table,
            plant_id_list=included_plants,
            plant_id_column=plant_id_column,
            process_pipeline_date=process_pipeline_date,
            kafka_offset=kafka_offset
        )

        agg_result_df = (
            completeness_df.join(F.broadcast(plant_mapping_df), "sap_plant_id", "inner")
            .filter(~F.col("plant_name").isin(excluded_plants))
            .select(
                F.lit(pipeline_name).alias("pipeline"),
                "plant_name",
                "sap_plant_id",
                F.lit(input_table).alias("table_name"),
                "pipeline_process_date",
                "total_kafka_offsets_count",
                F.col("missing_count").alias("missing_kafka_offsets_count"),
                "completeness_percentage"
            )
        )

        detail_result_df = (
            completeness_df
            .withColumn("missing_kafka_offsets", F.explode_outer("missing_offsets"))
            .join(F.broadcast(plant_mapping_df), "sap_plant_id", "inner")
            .filter(~F.col("plant_name").isin(excluded_plants))
            .select(
                F.lit(pipeline_name).alias("pipeline"),
                "plant_name",
                "sap_plant_id",
                F.lit(input_table).alias("table_name"),
                "pipeline_process_date",
                "missing_kafka_offsets"
            )
        )

        return agg_result_df, detail_result_df

    # Submit jobs
    futures = []
    with ThreadPoolExecutor(max_workers=6) as executor:
        for pipeline_name, pipeline_info in config["pipelines"].items():
            for table_info in pipeline_info.get("tables", []):
                futures.append(
                    executor.submit(job_for_table, pipeline_name, table_info, pipeline_info)
                )

        for future in as_completed(futures):
            agg, detail = future.result()
            if agg is not None:
                all_agg_results.append(agg)
            if detail is not None:
                all_detail_results.append(detail)

    if all_agg_results:
        final_agg_df = reduce(lambda x, y: x.unionByName(y, allowMissingColumns=True), all_agg_results)
    else:
        final_agg_df = spark.createDataFrame([], schema="pipeline STRING, plant_name STRING, sap_plant_id STRING, table_name STRING, pipeline_process_date DATE, total_kafka_offsets_count INT, missing_kafka_offsets_count INT, completeness_percentage DOUBLE")

    if all_detail_results:
        final_detail_df = reduce(lambda x, y: x.unionByName(y, allowMissingColumns=True), all_detail_results)
    else:
        final_detail_df = spark.createDataFrame([], schema="pipeline STRING, plant_name STRING, sap_plant_id STRING, table_name STRING, pipeline_process_date DATE, missing_kafka_offsets INT")

    return final_agg_df, final_detail_df

def write_to_output_tables(aggregated_output_table, details_output_table, final_agg_df, final_detail_df) -> None:
    """
    Write aggregated and detailed results to output tables.
    @param aggregated_output_table: Name of the aggregated output table.
    @param details_output_table: Name of the detailed output table.
    @param final_agg_df: Aggregated results DataFrame.
    @param final_detail_df: Detailed results DataFrame.
    @return: None
    """

    tables_to_write = [
        (final_agg_df, aggregated_output_table),
        (final_detail_df, details_output_table)
    ]

    date_col = "pipeline_process_date"

    today = datetime.now().date()
    cutoff_date = today - timedelta(days=31)

    for df, output_table in tables_to_write:
        # Contains data for last 3 days
        df.cache()

        # For details table: only keep non-null missing_kafka_offsets
        if output_table == details_output_table:
            df = df.filter(F.col("missing_kafka_offsets").isNotNull())

        # Check if DataFrame is empty
        if df.limit(1).count() == 0:
            logger.info(f"Skipping write as there are no missing kafka offsets.")
            continue

        # --- Check if table exists ---
        table_exists = True
        try:
            spark.table(output_table)
        except AnalysisException:
            table_exists = False

        if not table_exists:
            logger.info(f"Table {output_table} does not exist. Creating it.")
            (
                df.write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .saveAsTable(output_table)
            )
            logger.info(f"Initial full load completed for {output_table}")
            continue

        # --- Define DeltaTable after confirming existence ---
        delta_table = DeltaTable.forName(spark, output_table)

        # Align schema
        existing_schema = delta_table.toDF().schema
        for field in existing_schema:
            if field.name in df.columns:
                df = df.withColumn(field.name, F.col(field.name).cast(field.dataType))

        # Define merge keys
        if output_table == aggregated_output_table:
            key_cols = ["pipeline", "plant_name", "sap_plant_id", "pipeline_process_date", "table_name"]
        else:
            key_cols = ["pipeline", "plant_name", "sap_plant_id", "pipeline_process_date", "table_name", "missing_kafka_offsets"]

        merge_condition = " AND ".join([f"target.{c} = source.{c}" for c in key_cols])

        logger.info(f"Performing MERGE into {output_table} for data")

        (
            delta_table.alias("target")
            .merge(
                source=df.alias("source"),
                condition=merge_condition
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

        # Delete records older than 30 days
        delta_table.delete(F.col(date_col) < F.lit(str(cutoff_date)))
        logger.info(f"Deleted records older than {cutoff_date} from {output_table}")

def main() -> None:
    """
    Main function to orchestrate the data completeness monitoring process.
    """
    # Log start time
    start_time = datetime.now()
    logger.info(f"Script started at: {start_time}")

    # Load config, create tables, process data, and write to output tables
    config = load_pipeline_config()
    aggregated_output_table, details_output_table = get_output_table_names(config)
    create_monitoring_tables(config,aggregated_output_table,details_output_table)
    final_agg_df, final_detail_df = process_pipeline_monitoring_data(config)
    write_to_output_tables(aggregated_output_table,details_output_table,final_agg_df,final_detail_df)

    # Log end time
    end_time = datetime.now()
    logger.info(f"Script completed at: {end_time}")

    # calculate the total duration of the script
    duration = end_time - start_time
    logger.info(f"Total duration: {duration}")

    logger.info("Execution complete!")

if __name__ == "__main__":
    main()