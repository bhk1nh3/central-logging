import os
import yaml
from pyspark.sql import functions as F
from datetime import datetime
import math
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def get_yaml_config(filename: str = "plant_config.yaml") -> dict:
    """
    Fetches and loads the YAML configuration file from the same directory as the current notebook.

    Args:
        filename (str): Name of the YAML configuration file.

    Returns:
        dict: Loaded configuration data from the YAML file.
    """
    # notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    # yaml_path = "/Workspace" + "/".join(notebook_path.split("/")[:-1]) + f"/{filename}"

    # script_dir = os.path.dirname(os.path.abspath(__file__))  # Path where notebook.py resides
    # script_dir = os.getcwd()
    # yaml_path = os.path.join(script_dir, filename)
    #
    # logger.info(f"yaml_path",yaml_path)

    with open(filename, "r") as f:
        config = yaml.safe_load(f)

    return config


def create_output_table(config: dict):
    """
    Creates the output table if it doesn't already exist.

    Args:
        config (dict): Configuration containing OUTPUT_TABLE name.
    """
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {config["OUTPUT_TABLE"]} (
        pipeline STRING,
        plant_name STRING,
        sap_plant_id STRING,
        table_name STRING,
        last_modified TIMESTAMP,
        current_timestamp TIMESTAMP,
        age_minutes DOUBLE
    )
    USING DELTA
    """)
    print(f"Output table verified: {config['OUTPUT_TABLE']}")


def process_pipelines(config: dict):
    """
    Processes all pipelines and collects monitoring results.

    Args:
        config (dict): Configuration dictionary containing pipeline and table info.

    Returns:
        list: List of tuples with monitoring results.
    """
    results = []
    current_time = datetime.now()

    for pipeline_name, pipeline_info in config["pipelines"].items():
        input_table = pipeline_info["table"]
        plants = pipeline_info["plants"]

        print(f"Processing pipeline: {pipeline_name} (table: {input_table})")

        for plant_name, plant_info in plants.items():
            sap_plant_id = plant_info["sap_plant_id"]

            try:
                df = (
                    spark.read.table(input_table)
                    .filter(F.col("sap_plant_id") == sap_plant_id)
                    .select("sap_plant_id", F.col("_metadata.file_modification_time").alias("last_modified"))
                )

                max_mod_df = df.agg(F.max("last_modified").alias("last_modified")).collect()[0]
                last_modified = max_mod_df["last_modified"]

                if last_modified is None:
                    print(f"No data for plant '{plant_name}', skipping")
                    continue

                age_minutes = float(math.ceil((current_time.timestamp() - last_modified.timestamp()) / 60))

                results.append((
                    pipeline_name,
                    plant_name,
                    sap_plant_id,
                    input_table,
                    last_modified,
                    current_time,
                    age_minutes
                ))

            except Exception as e:
                print(f"Error processing plant '{plant_name}' in pipeline '{pipeline_name}': {e}")

    return results


def write_results_to_table(results: list, config: dict):
    """
    Writes monitoring results to the Delta table.

    Args:
        results (list): List of monitoring results to write.
        config (dict): Configuration containing OUTPUT_TABLE name.
    """
    if results:
        result_df = spark.createDataFrame(
            results,
            schema=["pipeline", "plant_name", "sap_plant_id", "table_name", "last_modified", "current_timestamp", "age_minutes"]
        )
        result_df.write.format("delta").mode("overwrite").saveAsTable(config['OUTPUT_TABLE'])
        print(f" Monitoring data written to {config['OUTPUT_TABLE']}")
    else:
        print("No monitoring data to write.")


def main():
    """
    Executes the entire monitoring workflow:
    - Loads config
    - Creates table if not exists
    - Processes pipelines
    - Writes results to table
    """
    config = get_yaml_config()
    create_output_table(config)
    results = process_pipelines(config)
    write_results_to_table(results, config)


main()
