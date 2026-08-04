from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import subprocess
import argparse



def check_partition_exists(hdfs_path):
    """Check if an HDFS path exists"""
    cmd = f"hdfs dfs -test -e {hdfs_path}"
    try:
        subprocess.check_output(cmd, shell=True)
        return True
    except subprocess.CalledProcessError:
        return False

def main():
    """inside main"""
    parser = argparse.ArgumentParser("Arguments to the script are :[PLANT] ")
    parser.add_argument('plant', type=str, help='plant name. e.g., CLJP , JUP')
    args = parser.parse_args()
    plant = args.plant
    f"PLANT {plant}"
    target_parameter_table = "share_mes_qdata.parameter_results_spi"
    target_components_ab_table = "share_mes_qdata.components_ab_spi"
    target_spi_component = "share_mes_qdata.single_pin_insertion_component"

    # Create a SparkSession (not needed in Spark shell)
    spark = SparkSession.builder.getOrCreate()

    #initialize line_number values as per plant
    if plant == "CLJP":
        line_number = ('0271', '0272', '0273', '0274', '0275', '0276', '0277', '0278', '0279', '1313')
    elif plant == "JUP":
        line_number = ()
    f"line_number are {line_number}"
    try:
        # Read data from the parameter_results table for the last 90 days and filter by line numbers
        spiDF = spark.sql(f"""
            SELECT location_result_uid, result_date, uniquepart_id, location_id, line_number,
                   process_number, type_number, type_variant, machine_id, param_name,
                   result_timestamp, lower_tolerance, upper_tolerance, result, result_state,
                   parameter_results_state, unit
            FROM proc_mes_qdata.parameter_results
            WHERE result_date >= DATE_SUB(CAST(current_timestamp() AS DATE), 90)
              AND line_number IN {line_number}
            """)

        # Write the data to the target SPI Hive table
        spiDF.write.mode('overwrite').option("path", "/share/mes_qdata/mes_spi/parameter_results_spi").saveAsTable(target_parameter_table)

        # Read data from the components_ab table
        spiCDF = spark.sql(f"""
            SELECT uniquepart_id, component_batch, result_timestamp, component_refdes
            FROM proc_mes_qdata.components_ab
            WHERE result_date >= DATE_SUB(CAST(current_timestamp() AS DATE), 90)
              AND component_type = "B"
              AND line_number IN {line_number}
        """)

        # Write the data to the target SPI Hive table
        spiCDF.write.mode('overwrite').option("path", "/share/mes_qdata/mes_spi/components_ab_spi").saveAsTable(target_components_ab_table)

        # Join data from different tables to create the final dataframe spiCompDF
        spiCompDF = spark.sql("""
            SELECT a.* FROM (
                SELECT s.*, com.uniquepart_id AS component_uniquepart_id, com.component_batch,
                       com.component_refdes, mat.mat_id, mat.lbl_customer_part_no,
                       mat.lbl_supplier_id, mat.lbl_manufacturer_location, mat.lbl_package_id,
                       mat.lbl_batch_1, reftb.pin_type, reftb.insertion_method, reftb.pin_part_number
                FROM (
                    SELECT pr.location_result_uid, pr.uniquepart_id, pr.location_id, pr.line_number,
                           CAST(pr.result_timestamp AS DATE) date_filter, pr.result_state,
                           pr.process_number, pr.type_number, pr.type_variant, pr.machine_id,
                           pr.result_timestamp AS result_date, pr.param_name,
                           CASE
                               WHEN (pr.param_name LIKE 'F_press%' OR pr.param_name LIKE 'F_centering%')
                               THEN CONCAT(SPLIT_PART(pr.param_name, '_', 1), '_', SPLIT_PART(pr.param_name, '_', 2))
                               WHEN pr.param_name LIKE 'Press_in_depth%'
                               THEN CONCAT(SPLIT_PART(pr.param_name, '_', 1), '_', SPLIT_PART(pr.param_name, '_', 2), '_', SPLIT_PART(pr.param_name, '_', 3))
                           END AS parameter_name,
                           CASE
                               WHEN (pr.param_name LIKE 'F_press%' OR pr.param_name LIKE 'F_centering%')
                               THEN SPLIT_PART(pr.param_name, '_', 3)
                               WHEN pr.param_name LIKE 'Press_in_depth%'
                               THEN SPLIT_PART(pr.param_name, '_', 4)
                           END AS board_number,
                           CASE
                               WHEN (pr.param_name LIKE 'F_press%' OR pr.param_name LIKE 'F_centering%')
                               THEN REGEXP_REPLACE(pr.param_name, CONCAT(SPLIT_PART(pr.param_name, '_', 1), '_', SPLIT_PART(pr.param_name, '_', 2), '_', SPLIT_PART(pr.param_name, '_', 3), '_'), '')
                               WHEN pr.param_name LIKE 'Press_in_depth%'
                               THEN REGEXP_REPLACE(pr.param_name, CONCAT(SPLIT_PART(pr.param_name, '_', 1), '_', SPLIT_PART(pr.param_name, '_', 2), '_', SPLIT_PART(pr.param_name, '_', 3), '_', SPLIT_PART(pr.param_name, '_', 4), '_'), '')
                           END AS reference_designator,
                           CAST(pr.lower_tolerance AS DOUBLE) AS lower_tolerance,
                           CAST(pr.upper_tolerance AS DOUBLE) AS upper_tolerance,
                           pr.unit, CAST(pr.result AS INT) AS parameter_result_value,
                           CAST(pr.parameter_results_state AS INT) AS parameter_result_state
                    FROM share_mes_qdata.parameter_results_spi pr
                    WHERE pr.param_name LIKE 'F_press%'
                       OR pr.param_name LIKE 'F_centering%'
                       OR pr.param_name LIKE 'Press_in_depth%'
                ) s
                INNER JOIN (
                    SELECT uniquepart_id, component_batch, CAST(result_timestamp AS DATE) AS assign_timestamp, component_refdes
                    FROM share_mes_qdata.components_ab_spi
                ) com ON com.uniquepart_id = s.uniquepart_id
                      AND com.assign_timestamp = s.date_filter
                      AND s.reference_designator = com.component_refdes
                INNER JOIN proc_matdb.mat_data mat ON com.component_batch = mat.mat_id
                INNER JOIN share_mes_qdata.single_pin_insertion_reference_table reftb ON reftb.pin_part_number = mat.lbl_customer_part_no
            ) a
        """)

        # Get current date and previous date
        current_date = spark.sql("SELECT current_date()").collect()[0][0]
        previous_date = spark.sql(f"SELECT date_sub('{current_date}', 1)").collect()[0][0]

        # Paths for current_date and previous_date partitions
        current_partition_path = f"/share/mes_qdata/mes_spi/single_pin_insertion_component/date_filter={current_date}"
        previous_partition_path = f"/share/mes_qdata/mes_spi/single_pin_insertion_component/date_filter={previous_date}"

        # Check if the partition for current_date exists
        if check_partition_exists(current_partition_path):
            print(f"Overwriting existing partition for current_date: {current_partition_path}")
            # Overwrite the partition for current_date if it exists
            spiCompDF.filter(col("date_filter") == current_date).write.mode('overwrite') \
                .option("path", current_partition_path).format("parquet").save()
        else:
            print(f"Creating new partition for current_date: {current_partition_path}")
            # Create and write the partition for current_date if it does not exist
            spiCompDF.filter(col("date_filter") == current_date).write.mode('overwrite') \
                .option("path", current_partition_path).format("parquet").save()

        # Check if the partition for previous_date exists
        if check_partition_exists(previous_partition_path):
            print(f"Overwriting existing partition for previous_date: {previous_partition_path}")
            # Overwrite the partition for previous_date if it exists
            spiCompDF.filter(col("date_filter") == previous_date).write.mode('overwrite') \
                .option("path", previous_partition_path).format("parquet").save()
        else:
            print(f"Creating new partition for previous_date: {previous_partition_path}")
            # Create and write the partition for previous_date if it does not exist
            spiCompDF.filter(col("date_filter") == previous_date).write.mode('overwrite') \
                .option("path", previous_partition_path).format("parquet").save()

        # Refresh the partitions
        spark.sql("ALTER TABLE share_mes_qdata.single_pin_insertion_component RECOVER PARTITIONS")
        spark.sql("REFRESH TABLE share_mes_qdata.single_pin_insertion_component")

        print("Data loaded successfully.")

    except Exception as e:
        print("Error:", str(e))
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
