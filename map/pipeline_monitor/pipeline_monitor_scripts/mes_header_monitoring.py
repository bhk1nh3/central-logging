"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4.
"""

from datetime import datetime, timedelta
from pyspark.sql.types import (StructType,StructField,StringType,IntegerType,TimestampType,DateType)
from pyspark.sql.functions import (col,expr,trim,when,lit,concat_ws,current_timestamp,current_date)
from logging_setup import setup_logging
from common_functions import (load_config,get_output_table_name)

logger = setup_logging()

def get_validation_schema() -> StructType:

    return StructType([
        StructField("pipeline", StringType(), True),
        StructField("topic", StringType(), True),
        StructField("partition", IntegerType(), True),
        StructField("offset", StringType(), True),
        StructField("message_timestamp", TimestampType(), True),
        StructField("validation_error", StringType(), True),
        StructField("processed_at", TimestampType(), True),
        StructField("date", DateType(), True),
    ])


def create_validation_table(output_table: str) -> None:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {output_table}
        (
            pipeline STRING,
            topic STRING,
            partition INT,
            offset STRING,
            message_timestamp TIMESTAMP,
            validation_error STRING,
            processed_at TIMESTAMP,
            date DATE
        )
        USING DELTA
    """)

    logger.info(f"Validation table verified: {output_table}")


def get_kafka_dataframe(kafka_conf,topic_name,start_time,end_time):
    secret_scope = kafka_conf["secret_scope"]

    username = dbutils.secrets.get(scope=secret_scope,key=kafka_conf["mes_api_key"])
    password = dbutils.secrets.get(scope=secret_scope,key=kafka_conf["mes_api_secret"])

    sasl_config = (
        f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule '
        f'required username="{username}" password="{password}";'
    )

    return (
        spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers",kafka_conf["bootstrap_servers"])
        .option("subscribe",topic_name)
        .option("startingTimestamp",int(start_time.timestamp() * 1000))
        .option("endingTimestamp",int(end_time.timestamp() * 1000))
        .option("kafka.security.protocol",kafka_conf["security_protocol"])
        .option("kafka.sasl.mechanism",kafka_conf["sasl_mechanism"])
        .option("kafka.sasl.jaas.config",sasl_config)
        .option("includeHeaders","true")
        .load()
    )


def validate_mes_headers(config,output_table):

    kafka_conf = config["kafka_config"]
    mes_config = config["pipelines"]["MES"]

    # Last 2 hours window
    end_time = datetime.now()
    start_time = end_time - timedelta(hours=24))

    total_failures = 0

    for topic_config in mes_config["topics"]:
        topic_template = topic_config["topic"]
        excluded_plants = {
            plant.lower()
            for plant in topic_config.get(
                "exclude_plants",
                []
            )
        }

        for plant_name, plant_info in config["plants"].items():
            if plant_name.lower() in excluded_plants:
                continue

            topic_name = topic_template.replace("{sap_plant_id}",plant_info["sap_plant_id"])
            logger.info(f"Validating topic: {topic_name}")

            try:
                df = get_kafka_dataframe(kafka_conf,topic_name,start_time,end_time)
                df_validation = (
                    df

                    .withColumn(
                        "mes_instance",
                        expr("""
                            CAST(
                                try_element_at(
                                    transform(
                                        filter(
                                            headers,
                                            x -> x.key = 'mes_instance'
                                        ),
                                        x -> x.value
                                    ),
                                    1
                                ) AS STRING
                            )
                        """)
                    )

                    .withColumn(
                        "payload_identifier",
                        expr("""
                            CAST(
                                try_element_at(
                                    transform(
                                        filter(
                                            headers,
                                            x -> x.key = 'payload_identifier'
                                        ),
                                        x -> x.value
                                    ),
                                    1
                                ) AS STRING
                            )
                        """)
                    )

                    .withColumn(
                        "mes_instance_error",
                        when(
                            col("mes_instance").isNull()
                            | (trim(col("mes_instance")) == ""),
                            lit(
                                "mes_instance should not be empty or null"
                            )
                        )
                    )

                    .withColumn(
                        "payload_identifier_error",
                        when(
                            col("payload_identifier").isNull()
                            | (trim(col("payload_identifier")) == ""),
                            lit(
                                "payload_identifier should not be empty or null"
                            )
                        )
                    )

                    .filter(
                        col("mes_instance_error").isNotNull()
                        |
                        col("payload_identifier_error").isNotNull()
                    )

                    .withColumn(
                        "validation_error",
                        concat_ws(
                            "; ",
                            col("mes_instance_error"),
                            col("payload_identifier_error")
                        )
                    )

                    .select(
                        lit("MES").alias("pipeline"),
                        lit(topic_name).alias("topic"),
                        col("partition"),
                        col("offset").cast("string"),
                        col("timestamp").alias(
                            "message_timestamp"
                        ),
                        col("validation_error"),
                        current_timestamp().alias(
                            "processed_at"
                        ),
                        current_date().alias("date")
                    )
                )

                failure_count = df_validation.count()

                if failure_count > 0:
                    (
                        df_validation.write
                        .format("delta")
                        .mode("append")
                        .saveAsTable(output_table)
                    )
                    total_failures += failure_count

                    logger.info(
                        f"{failure_count} failures written "
                        f"for topic {topic_name}"
                    )

                else:
                    logger.info(f"No failures found for {topic_name}")

            except Exception as ex:
                logger.error(
                    f"Validation failed for "
                    f"{topic_name}: {str(ex)}"
                )

    logger.info(
        f"Total validation failures: {total_failures}"
    )


def main():
    print("***** MES HEADER VALIDATION SCRIPT STARTED *****")
    config = load_config("table_topic_config.yml")
    output_table = get_output_table_name(config,"mes_header_validation")
    create_validation_table(output_table)
    validate_mes_headers(config,output_table)
    logger.info("MES header validation completed")


if __name__ == "__main__":
    main()