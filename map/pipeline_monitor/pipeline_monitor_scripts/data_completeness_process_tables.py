import re
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.functions import lit, current_timestamp
from typing import List
from concurrent.futures import ThreadPoolExecutor
from pyspark.sql.functions import current_timestamp
from datetime import date, timedelta, datetime
from logging_setup import setup_logging
from common_functions import load_config, get_output_table_name
from data_completeness_monitoring import create_monitoring_tables

logger = setup_logging()

# pattern to fetch the process table names
# example process table name : 0780_rtp2ap1_process_110
# here sapplantid = 0780, messource = rtp2ap1 and processnumber = 110
PROCESS_TABLE_PATTERN = re.compile(r"^(?P<sapplantid>\d{4})_(?P<messource>[a-zA-Z0-9]+)_process_(?P<processnumber>\d+)$")

# define constants
PROCESS_REFERENCE_TABLE = "bmlpdp_x_me_emea_p.x_mesx_harmonization.process_reference"
PARAMETER_RESULTS_TABLE = "bmlpdp_x_me_emea_p.x_mesx_raw_structured.mes_dp_parameter_results"

def fetch_process_tables_list(database: str) -> list[str]:
    """
    Find tables matching: <sapplantid>_<messource>_process_<processnumber>
    Example output : ["bmlpdp_x_me_emea_p.x_mesx_raw_structured.0780_rtp2ap1_process_110","0780","rtp2ap1",110]
    @param database : schema name where the process tables are deployed
    @return : list containing process_table name, mes_source, sap_plant_id, process_number
    """
    tables_df = spark.sql(f"SHOW TABLES IN {database}")

    result = []

    for row in tables_df.collect():
        table_name = row.tableName
        match = PROCESS_TABLE_PATTERN.match(table_name)

        if match:
            result.append({
                "table_name": f"{database}.{table_name}",
                "mes_source" : match.group("messource"),
                "sap_plant_id": match.group("sapplantid"),
                "process_number": int(match.group("processnumber"))
            })

    return result

def get_included_params(sap_plant_id: str, process_number: int, mes_source: str)->DataFrame:
    """
    Fetch all the param_names and details which are marked as INCLUDED
    @param sap_plant_id : sap_plant_id of the required process table
    @param process_number : process number of the required process
    @param mes_source : mes instance name

    @return: filtered process_reference data w.r.t the params
    """
    df = (
        spark.table(PROCESS_REFERENCE_TABLE)
        .filter(
            (F.col("sap_plant_id") == sap_plant_id) &
            (F.col("process_number") == process_number) &
            (F.col("mes_instance") == mes_source) &
            (F.col("mode") == "INCLUDE")
        )
        .select(
            "sap_plant_id",
            F.col("mes_instance").alias("mes_source"),
            "process_number",
            "line_number",
            "param_name"
        )
        .distinct()
    )
    return df


class CompletenessPipeline:
    """
    Pipeline to calculate completeness metrics for a given process table,
    plant, mes_source, and process number for a specific date.
    """
    def __init__(self, process_table, mes_source, sap_plant_id, process_number, start_date):
        """
        Initialize CompletenessPipeline.

        @param process_table: Fully qualified process table name.
        @param mes_source: MES source system identifier.
        @param sap_plant_id: SAP plant ID.
        @param process_number: Process number.
        @param start_date: Date (YYYY-MM-DD) for which completeness is calculated.

        @return: None
        """
        self.process_table = process_table
        self.mes_source = mes_source
        self.sap_plant_id = sap_plant_id
        self.process_number = process_number
        self.start_date = start_date

    def filter_required_params(self):
        """
        Filters parameter results to retain only required (included) parameters
        for the given plant, MES source, process number, and date.
        @param: None (uses instance attributes)

        @return: DataFrame containing distinct expected records (uniquepart_id, sap_plant_id, result_date, process_number, line_number)
        """
        process_reference_df = get_included_params(
            self.sap_plant_id,
            self.process_number,
            self.mes_source
        )

        parameter_results_df = spark.table(PARAMETER_RESULTS_TABLE)

        params_df = (
            parameter_results_df.alias("pr")
            .join(
                process_reference_df.alias("ref"),
                on=["sap_plant_id", "mes_source","process_number","line_number", "param_name"],
                how="inner"
            )
            .filter(
                (F.col("pr.sap_plant_id") == self.sap_plant_id) &
                (F.col("pr.process_number") == self.process_number) &
                (F.col("pr.mes_source") == self.mes_source) &
                (F.col("pr.result_date") == F.lit(self.start_date))
            )
            .select(
                F.col("pr.uniquepart_id"),
                F.col("pr.sap_plant_id"),
                F.col("pr.result_date"),
                F.col("pr.process_number"),
                F.col("pr.line_number")
            )
            .distinct()
        )

        return params_df

    def join_dfs(self):
        """
        Joins expected parameter records with actual process records
        to determine which expected parts were processed.

        @param: None (uses instance attributes)

        @return: DataFrame containing joined expected and actual records
        """
        filtered_params_df = self.filter_required_params()

        process_df = (
            spark.table(self.process_table)
            .filter(
                (F.col("sap_plant_id") == self.sap_plant_id) &
                (F.col("process_number") == self.process_number) &
                (F.col("result_date") == F.lit(self.start_date))
            )
            .select(
                "uniquepart_id",
                "sap_plant_id",
                "result_date",
                "process_number",
                "line_number"
            )
            .distinct()
        )

        joined_df = (
            filtered_params_df.alias("expected")
            .join(
                process_df.alias("actual"),
                on=[
                    "uniquepart_id",
                    "sap_plant_id",
                    "result_date",
                    "process_number",
                    "line_number"
                ],
                how="left"
            )
        )

        return joined_df

    def calculate_metrics(self):
        """
        Calculates completeness metrics by comparing expected vs actual
        processed parts and computing the completeness percentage.

        @param: None (uses instance attributes)

        @return: DataFrame containing the data completeness metrics
        """
        joined_df = self.join_dfs()

        df = (
            joined_df
            .groupBy("result_date")
            .agg(
                F.countDistinct("expected.uniquepart_id").alias("expected_count"),
                F.countDistinct("actual.uniquepart_id").alias("actual_count")
            )
            .withColumn(
                "missing_count",
                F.col("expected_count") - F.col("actual_count")
            )
            .withColumn(
                "completeness_percentage",
                F.when(
                    F.col("expected_count") == 0,
                    F.lit(0.0)
                ).otherwise(
                    F.round(
                        (F.col("actual_count") / F.col("expected_count")) * 100,
                        2
                    )
                )
            )
            .select(
                F.lit(self.sap_plant_id).alias("sap_plant_id"),
                F.col("actual_count").cast("int").alias("actual_kafka_offsets_count"),
                F.col("missing_count").cast("int").alias("missing_kafka_offsets_count"),
                "completeness_percentage",
                F.lit(self.process_table).alias("table_name"),
                F.col("result_date").cast("date").alias("pipeline_process_date")
            )
        )

        return df

def create_replacewhere_condition(df: DataFrame, partition_cols: List[str]) -> str:
    """
    Creates a replaceWhere predicate covering required columns in the DF.

    @param df : final_dataFrame, to be written to the table.
    @param partition_cols : list of partition column names

    @returns predicates string
    """
    # predicate defines the slice of the table for which this DataFrame is the source of truth.
    predicates = []

    for col in partition_cols:
        values = [row[col] for row in df.select(col).distinct().collect()]
        if len(values) == 1:
            predicates.append(f"{col} = '{values[0]}'")
        else:
            quoted = ",".join([f"'{v}'" for v in values])
            predicates.append(f"{col} IN ({quoted})")

    return " AND ".join(predicates)

def run_in_parallel(
        process_table_configs,
        start_date: str,
        max_workers: int,
        target_table: str,
        plant_name:dict
):
    """
    Executes completeness calculation in parallel for multiple process tables
    and writes results into the target Delta table using overwrite + replaceWhere.

    @param process_table_configs: List of process table configuration dictionaries.
    @param start_date: Date (YYYY-MM-DD) for which completeness is calculated.
    @param max_workers: Maximum number of parallel threads.
    @param target_table : name of the target table fetched from config

    @return: None
    """
    def task(cfg):
        """
        Worker task that calculates metrics for a single process configuration
        and writes the result to the target table.

        @param cfg: Dictionary containing process table configuration.
        @return: None
        """
        pipeline = CompletenessPipeline(
            process_table=cfg["table_name"],
            mes_source=cfg["mes_source"],
            sap_plant_id=cfg["sap_plant_id"],
            process_number=cfg["process_number"],
            start_date=start_date
        )

        df = pipeline.calculate_metrics()

        df = (
            df
            .withColumn("insert_timestamp", current_timestamp()) # make to insert_date ?
            .withColumn("pipeline", lit("pivoting"))
            .withColumn("plant_name",lit(plant_name.get(cfg["sap_plant_id"])))
            .withColumn("kafka_partition", F.lit(0))
        )

        df.select(
            "pipeline",
            "plant_name",
            "sap_plant_id",
            "table_name",
            "pipeline_process_date",
            "kafka_partition",
            "actual_kafka_offsets_count",
            "missing_kafka_offsets_count",
            "completeness_percentage",
            "insert_timestamp"
        )

        df = df.dropna(subset=["sap_plant_id", "table_name", "pipeline_process_date"])

        if df.isEmpty():
            logger.info(f"No valid rows for {cfg['table_name']} — skipping write")
            return

        partition_cols = ["pipeline","sap_plant_id","table_name","pipeline_process_date"]
        replace_where = create_replacewhere_condition(df, partition_cols)
        df.write.format("delta").mode("overwrite").option("replaceWhere",replace_where).saveAsTable(target_table)

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = list(executor.submit(task, cfg) for cfg in process_table_configs)

        for future in futures:
            try:
                future.result()
            except Exception as e:
                logger.info(f"Error in thread: {e}")

    logger.info("Computing and writing completeness metrics for process tables is complete!")

def main():
    """
    Entry point of the completeness job.
    Creates target table (if not exists), discovers process tables,
    and executes completeness calculation for yesterday's date in parallel.
    """
    # Log start time
    log_start_time = datetime.now()
    logger.info(f"Script started at: {log_start_time}")
    config = load_config("plant_config.yml")
    TARGET_TABLE = get_output_table_name(config,"AGGREGATED_OUTPUT_TABLE")
    create_monitoring_tables(spark,TARGET_TABLE)

    plant_lookup = {v["sap_plant_id"]: k for k, v in config["plants"].items()}

    yesterday = (date.today() - timedelta(days=1)).strftime("%Y-%m-%d")

    process_table_configs = fetch_process_tables_list(config["PROCESS_TABLES_SCHEMA"])
    print(f"Number of process tables identified : {len(process_table_configs)}")

    run_in_parallel(
        process_table_configs=process_table_configs,
        start_date=yesterday,
        max_workers=8,
        target_table=TARGET_TABLE,
        plant_name=plant_lookup
    )

    # Log end time
    log_end_time = datetime.now()
    logger.info(f"Script completed at: {log_end_time}")

    # calculate the total duration of the script
    duration = log_end_time - log_start_time
    logger.info(f"Execution completed in : {duration}")

if __name__ == "__main__":
    main()