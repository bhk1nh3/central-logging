import dbutils
import yaml
from pyspark.pandas import spark
from pyspark.sql import functions as F
from datetime import datetime
import math

# PARAMETERS
DATABRICKS_CATALOG_NAME = "bmlpdp_x_me_emea_d"
OUTPUT_TABLE = f"{DATABRICKS_CATALOG_NAME}.x_ops_raw_unstructured.monitoring_test"
YAML_FILENAME = "plants_config.yaml"

# Load YAML config from same folder as notebook
notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
yaml_path = "/Workspace" + "/".join(notebook_path.split("/")[:-1]) + f"/{YAML_FILENAME}"

with open(yaml_path, "r") as f:
    config = yaml.safe_load(f)

# Create output table if it doesn't exist
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {OUTPUT_TABLE} (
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

results = []
current_time = datetime.now()

for pipeline_name, pipeline_info in config["pipelines"].items():
    table_suffix = pipeline_info["table"]
    input_table = f"{DATABRICKS_CATALOG_NAME}.{table_suffix}"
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
                print(f"No data for plant {plant_name}, skipping")
                continue

            age_minutes = float(math.ceil((current_time.timestamp() - last_modified.timestamp()) / 60))

            results.append((
                pipeline_name,
                plant_name,
                plant_info["sap_plant_id"],
                input_table,
                last_modified,
                current_time,
                age_minutes
            ))

        except Exception as e:
            print(f" Error processing plant {plant_name} in pipeline {pipeline_name}: {e}")

if results:
    result_df = spark.createDataFrame(
        results,
        schema=["pipeline", "plant_name", "sap_plant_id", "table_name", "last_modified", "current_timestamp", "age_minutes"]
    )
    result_df.write.format("delta").mode("overwrite").saveAsTable(OUTPUT_TABLE)
    print(f"Monitoring data written to {OUTPUT_TABLE}")
else:
    print("No monitoring data to write.")