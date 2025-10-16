"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import os
import yaml
from pyspark.sql import DataFrame
from pyspark.sql import functions as F , Window
from datetime import datetime, timedelta
from logging_setup import setup_logging
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from delta.tables import DeltaTable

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

def create_monitoring_tables(config) -> None:
    """
    Create the Delta output table if it does not exist.
    @param config: Fully qualified name of the Delta table fetch from config.
    """
    aggregated_output_table,details_output_table = get_output_table_names(config)
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {aggregated_output_table} (
        pipeline STRING COMMENT 'pipeline name',
        plant_name STRING COMMENT 'plant name',
        sap_plant_id STRING COMMENT 'SAP plant id',
		pipeline_process_date DATE COMMENT 'timestamp at which the processed record was written to the table',
        table_name STRING COMMENT 'table name',
        total_kafka_offsets_count INT COMMENT 'expected count of kafka offsets',
        missing_kafka_offsets_count INT COMMENT 'missing count of kafka offsets',
        missing_percentage FLOAT COMMENT 'missing kafka offsets percentage'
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

def define_kafka_offset_ctes(input_table, plant_id_list, plant_id_column, process_pipeline_date):
    """
    @param: input_table, plant_id_list, plant_id_column, process_pipeline_date.
    @return: dataframe with combined ctes.
    """

    df = spark.table(input_table)
    end_date = datetime.now().date() - timedelta(days=1)
    start_date = end_date - timedelta(days=5)

    # Filter once for all plants and date range
    all_offsets = (
        df.filter(
            (F.col(plant_id_column).isin(plant_id_list)) &
            (F.to_date(F.col(process_pipeline_date)).between(F.lit(start_date), F.lit(end_date)))
        )
        .select(
            F.to_date(F.col(process_pipeline_date)).alias("pipeline_process_date"),
            F.col(plant_id_column).alias("sap_plant_id"),
            F.col("kafka_offset").cast("int").alias("kafka_offset")
        )
        .dropDuplicates(["pipeline_process_date", "sap_plant_id", "kafka_offset"])
    )

    # Window for expected offsets
    w = Window.partitionBy("pipeline_process_date", "sap_plant_id").orderBy("kafka_offset")
    expected_offsets = all_offsets.withColumn(
        "expected_offset", F.lag("kafka_offset").over(w) + 1
    )

    # Identify missing offsets
    missing_offsets = (
        expected_offsets.alias("eo")
        .join(
            all_offsets.alias("ao"),
            on=[
                F.col("eo.pipeline_process_date") == F.col("ao.pipeline_process_date"),
                F.col("eo.sap_plant_id") == F.col("ao.sap_plant_id"),
                F.col("eo.expected_offset") == F.col("ao.kafka_offset")
            ],
            how="left"
        )
        .filter(F.col("ao.kafka_offset").isNull() & F.col("eo.expected_offset").isNotNull())
        .select(
            F.col("eo.pipeline_process_date").alias("missing_pipeline_process_date"),
            F.col("eo.sap_plant_id").alias("missing_sap_plant_id"),
            F.col("eo.expected_offset").alias("missing_kafka_offset")
        )
    )

    # Join expected_offsets with missing_offsets using distinct column names
    combined_df = expected_offsets.alias("eo").join(
        missing_offsets.alias("mo"),
        (F.col("eo.pipeline_process_date") == F.col("mo.missing_pipeline_process_date")) &
        (F.col("eo.sap_plant_id") == F.col("mo.missing_sap_plant_id")) &
        (F.col("eo.expected_offset") == F.col("mo.missing_kafka_offset")),
        how="left"
    ).select(
        F.col("eo.pipeline_process_date"),
        F.col("eo.sap_plant_id"),
        F.col("eo.kafka_offset"),
        F.col("eo.expected_offset"),
        F.col("mo.missing_kafka_offset")
    )

    return combined_df

def aggregate_kafka_offset_completeness(ctes_df):

    """
    @param: input_table, plant_id_list, plant_id_column, process_pipeline_date.
    @return: dataframe with combined ctes.
    """
    total_counts = (
        ctes_df.groupBy("pipeline_process_date", "sap_plant_id")
        .agg(F.countDistinct("kafka_offset").alias("total_kafka_offsets_count"))
    )

    missing_counts = (
        ctes_df.filter(F.col("missing_kafka_offset").isNotNull())
        .groupBy("pipeline_process_date", "sap_plant_id")
        .agg(F.count("missing_kafka_offset").alias("missing_count"))
    )

    result = (
        total_counts.alias("t")
        .join(missing_counts.alias("m"), ["pipeline_process_date", "sap_plant_id"], "left")
        .withColumn("missing_count", F.coalesce(F.col("m.missing_count"), F.lit(0)))
        .withColumn(
            "missing_percentage",
            F.round(
                (F.col("missing_count") * 100.0)
                / F.when(F.col("t.total_kafka_offsets_count") != 0, F.col("t.total_kafka_offsets_count")).otherwise(None),
                2
            )
        )
        .select(
            "sap_plant_id",
            "pipeline_process_date",
            "total_kafka_offsets_count",
            "missing_count",
            "missing_percentage"
        )
        .orderBy("pipeline_process_date")
    )
    return result

def get_kafka_offset_details(ctes_df):
    """
    Returns detailed missing Kafka offsets per pipeline_process_date and sap_plant_id.
    Input:
        ctes_df -> output of define_kafka_offset_ctes()
    Output:
        DataFrame with:
            sap_plant_id
            pipeline_process_date
            missing_kafka_offset
    """

    details_df = (
        ctes_df
        .filter(F.col("missing_kafka_offset").isNotNull())
        .select(
            "sap_plant_id",
            "pipeline_process_date",
            "missing_kafka_offset"
        )
        .orderBy("sap_plant_id", "pipeline_process_date", "missing_kafka_offset")
    )

    return details_df

def process_pipeline_monitoring_data(config: dict):

    plants = config["plants"]
    plant_mapping_data = [(p["sap_plant_id"], name) for name, p in plants.items()]
    plant_mapping_df = spark.createDataFrame(plant_mapping_data, ["sap_plant_id", "plant_name"])

    all_agg_results = []
    all_detail_results = []

    for pipeline_name, pipeline_info in config["pipelines"].items():
        tables = pipeline_info.get("tables", [])
        process_pipeline_date = pipeline_info.get("pipeline_process_timestamp_column", [])
        plant_id_column = pipeline_info.get("plant_id_column", "sap_plant_id")

        for table_info in tables:
            input_table = table_info["name"]
            excluded_plants = set(table_info.get("exclude_plants", []))

            included_plants = [p["sap_plant_id"] for name, p in plants.items() if name not in excluded_plants]
            if not included_plants:
                continue

            cte_df = define_kafka_offset_ctes(input_table, included_plants, plant_id_column, process_pipeline_date)
            agg_df = aggregate_kafka_offset_completeness(cte_df)
            detail_df = get_kafka_offset_details(cte_df)

            agg_result_df = (
                agg_df
                .join(plant_mapping_df, "sap_plant_id", "inner")
                .filter(~F.col("plant_name").isin(excluded_plants))
                .select(
                    F.lit(pipeline_name).alias("pipeline"),
                    "plant_name",
                    "sap_plant_id",
                    F.lit(input_table).alias("table_name"),
                    "pipeline_process_date",
                    "total_kafka_offsets_count",
                    F.col("missing_count").alias("missing_kafka_offsets_count"),
                    "missing_percentage"
                )
            )

            details_result_df = (
                detail_df
                .join(plant_mapping_df, "sap_plant_id", "inner")
                .filter(~F.col("plant_name").isin(excluded_plants))
                .select(
                    F.lit(pipeline_name).alias("pipeline"),
                    "plant_name",
                    "sap_plant_id",
                    F.lit(input_table).alias("table_name"),
                    "pipeline_process_date",
                    F.col("missing_kafka_offset").alias("missing_kafka_offsets")
                )
            )

            all_agg_results.append(agg_result_df)
            all_detail_results.append(details_result_df)

            # Union all tables
            # Union all aggregated results
            final_agg_df = all_agg_results[0]
            for df in all_agg_results[1:]:
                final_agg_df = final_agg_df.unionByName(df, allowMissingColumns=True)

            # Union all detail results
            final_detail_df = all_detail_results[0]
            for df in all_detail_results[1:]:
                final_detail_df = final_detail_df.unionByName(df, allowMissingColumns=True)

    return final_agg_df, final_detail_df

def write_to_output_tables(config) -> None:
    """
    Writes both aggregated and details DataFrames to their respective Delta tables,
    applying delete of oldest day and upsert logic.
    """

    # Get DataFrames and table names
    agg_result_df, details_result_df = process_pipeline_monitoring_data(config)
    aggregated_output_table, details_output_table = get_output_table_names(config)

    # Prepare list of DataFrame and corresponding table name
    tables_to_write = [
        (agg_result_df, aggregated_output_table),
        (details_result_df, details_output_table)
    ]

    key_columns = ["pipeline","sap_plant_id","pipeline_process_date"]

    # Loop through each table
    for df, output_table in tables_to_write:
        logger.info(f"Processing table: {output_table}")

        # Load Delta table
        delta_table = DeltaTable.forName(spark, output_table)

        # Check if table has data
        table_count = delta_table.toDF().count()
        if table_count > 0:
            delta_table.delete(condition="data_date < date_sub(current_date(), 29)")
            logger.info(f"Deleted oldest data from {output_table}")
        else:
            logger.info(f"Table {output_table} is empty — skipping delete step")

        # Build merge condition dynamically
        merge_condition = " AND ".join([f"target.{col} = source.{col}" for col in key_columns])

        # Perform merge/upsert
        (
            delta_table.alias("target")
            .merge(
                df.alias("source"),
                merge_condition
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        logger.info(f"Merge/upsert completed for {output_table}")

def main() -> None:
    """
    Execute the monitoring workflow:
    1. Load configuration.
    2. Create the monitoring table if it doesn't exist.
    3. Save results to the Delta table.
    """
    config = load_pipeline_config()
    create_monitoring_tables(config)
    write_to_output_tables(config)

if __name__ == "__main__":
    main()