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
from pyspark.sql import functions as F
from datetime import datetime, timedelta
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, IntegerType
from logging_setup import setup_logging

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


def get_output_table_name(config: dict) -> str:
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

    output_table = f"{catalog}.{config['OUTPUT_TABLE']}"
    return output_table


def create_monitoring_table(output_table: str) -> None:
    """
    Create the Delta monitoring table if it does not exist.

    @param output_table: Fully qualified name of the Delta table.
    """
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {output_table} (
        pipeline STRING,
        plant_name STRING,
        sap_plant_id STRING,
        table_name STRING,
        last_modified TIMESTAMP,
        current_timestamp TIMESTAMP,
        threshold_minutes INT,
        date DATE
    )
    USING DELTA
    """)
    logger.info(f"Monitoring table created or already exists: {output_table}")


def fetch_latest_modification_times(
        table_name: str, plant_id_list: list, plant_id_column: str
) -> DataFrame:
    """
    Fetch the latest file modification times for given plants from the specified table.

    @param table_name: Name of the source Delta table.
    @param plant_id_list: List of plant IDs to filter.
    @param plant_id_column: Column name in the table representing plant IDs.
    @return: Spark DataFrame with sap_plant_id and last_modified columns.
    """
    try:
        df = spark.read.table(table_name).filter(F.col(plant_id_column).isin(plant_id_list))

        last_24h_time = datetime.now() - timedelta(days=1)
        df = df.filter(F.col("_metadata.file_modification_time") >= F.lit(last_24h_time))

        df = (
            df.select(
                F.col(plant_id_column).alias("sap_plant_id"),
                F.col("_metadata.file_modification_time").alias("last_modified")
            )
            .groupBy("sap_plant_id")
            .agg(F.max("last_modified").alias("last_modified"))
        )

        return df

    except Exception as e:
        logger.error(f"Error fetching data from table '{table_name}': {e}")
        empty_schema = StructType([
            StructField("sap_plant_id", StringType(), True),
            StructField("last_modified", TimestampType(), True)
        ])
        return spark.createDataFrame([], empty_schema)


def process_single_table(task_data: dict) -> dict:
    """
    Process a single table for monitoring data collection.
    This function will be executed in parallel by Spark across executors.

    @param task_data: Dictionary containing all task parameters.
    @return: Dictionary with status information.
    """
    pipeline_name, table_info, plants, plant_id_column, pipeline_threshold, output_table = (
        task_data["pipeline_name"], task_data["table_info"], task_data["plants"],
        task_data["plant_id_column"], task_data["pipeline_threshold"], task_data["output_table"]
    )

    input_table = table_info["name"]
    excluded_plants = set(table_info.get("exclude_plants", []))
    table_threshold = table_info.get("threshold_minutes", pipeline_threshold)
    plant_thresholds = table_info.get("plant_thresholds", {})

    included_plants = {
        name: p for name, p in plants.items() if name not in excluded_plants
    }

    if not included_plants:
        logger.info(f"Skipping table {input_table}, all plants excluded: {excluded_plants}")
        return {"status": "skipped", "table": input_table, "reason": "all_plants_excluded"}

    plant_id_list = [p["sap_plant_id"] for p in included_plants.values()]
    logger.info(
        f"Processing table: {input_table} with column '{plant_id_column}', "
        f"table threshold: {table_threshold} min, "
        f"plant overrides: {plant_thresholds}, "
        f"{len(included_plants)} included plants"
    )

    # Create plant mapping DataFrame
    plant_mapping_data = [(p["sap_plant_id"], name) for name, p in plants.items()]
    plant_mapping_df = spark.createDataFrame(plant_mapping_data, ["sap_plant_id", "plant_name"])

    modification_df = fetch_latest_modification_times(input_table, plant_id_list, plant_id_column)

    threshold_expr = F.lit(table_threshold)
    for plant_name, threshold_value in plant_thresholds.items():
        threshold_expr = F.when(
            F.col("plant_name") == plant_name, threshold_value
        ).otherwise(threshold_expr)

    result_df = (
        modification_df
        .join(plant_mapping_df, "sap_plant_id", "inner")
        .filter(~F.col("plant_name").isin(excluded_plants))
        .select(
            F.lit(pipeline_name).alias("pipeline"),
            "plant_name",
            "sap_plant_id",
            F.lit(input_table).alias("table_name"),
            "last_modified",
            F.current_timestamp().alias("current_timestamp"),
            threshold_expr.alias("threshold_minutes"),
            F.to_date(F.current_timestamp()).alias("date")
        )
    )

    result_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(output_table)

    logger.info(
        f"Pipeline {pipeline_name}, Table {input_table} done. "
        f"Plants processed: {len(included_plants)}"
    )

    return {"status": "success", "table": input_table, "plants_count": len(included_plants)}


def process_pipeline_monitoring_data(config: dict, output_table: str) -> None:
    """
    Process monitoring data for all pipelines using Spark RDD parallelism.
    Uses RDD.map() to distribute tasks across Spark executors.

    This approach:
    1. Creates a list of all tasks (one per table)
    2. Parallelizes tasks using Spark RDD
    3. Each task runs independently on a Spark executor
    4. Utilizes all 8 cores automatically
    5. No Python threading or GIL limitations

    @param config: Configuration dictionary containing pipeline and plant details.
    @param output_table: Name of the Delta table to store monitoring results.
    """
    plants = config["plants"]

    tasks = []

    for pipeline_name, pipeline_info in config["pipelines"].items():
        tables = pipeline_info.get("tables", [])
        plant_id_column = pipeline_info.get("plant_id_column", "sap_plant_id")
        pipeline_threshold = pipeline_info.get("threshold_minutes", 60)

        logger.info(
            f"Preparing pipeline: {pipeline_name} with {len(tables)} tables "
            f"and default threshold: {pipeline_threshold} minutes"
        )

        for table_info in tables:
            task_data = {
                "pipeline_name": pipeline_name,
                "table_info": table_info,
                "plants": plants,
                "plant_id_column": plant_id_column,
                "pipeline_threshold": pipeline_threshold,
                "output_table": output_table
            }
            tasks.append(task_data)

    logger.info(f"Total tasks to process: {len(tasks)}")

    num_partitions = min(len(tasks), 16)

    tasks_rdd = spark.sparkContext.parallelize(tasks, numSlices=num_partitions)

    results = tasks_rdd.map(process_single_table).collect()

    # Log summary of results
    success_count = sum(1 for r in results if r["status"] == "success")
    skipped_count = sum(1 for r in results if r["status"] == "skipped")

    logger.info(
        f"Processing complete. Success: {success_count}, "
        f"Skipped: {skipped_count}, Total: {len(results)}"
    )


def main() -> None:
    """
    Execute the monitoring workflow using Spark's native RDD parallelism:
    1. Load configuration.
    2. Get the output table name.
    3. Create the monitoring table if it doesn't exist.
    4. Process all tables in parallel using Spark RDD.
    5. Each task writes independently to Delta table.

    Note: This uses Spark's distributed computing instead of Python threading,
    which is more efficient and utilizes all available cores (8 cores in this setup).
    """
    config = load_pipeline_config()
    output_table = get_output_table_name(config)
    create_monitoring_table(output_table)
    process_pipeline_monitoring_data(config, output_table)


if __name__ == "__main__":
    main()