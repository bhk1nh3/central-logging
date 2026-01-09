import os
from typing import List, Dict
from logging_setup import setup_logging

logger = setup_logging()


def list_tables_by_bundle_suffix(
        catalog_name: str = None,
        bundle_suffix: str = None
) -> List[str]:
    """
    List all tables with a specific bundle suffix across all schemas in a catalog.

    @param spark: SparkSession instance
    @param catalog_name: Catalog name (defaults to env var DATABRICKS_CATALOG_NAME)
    @param bundle_suffix: Bundle suffix to match (defaults to env var DATABRICKS_BUNDLE_SUFFIX)
    @return: List of fully qualified table names matching the bundle suffix
    """
    # Get catalog and bundle from environment if not provided
    if not catalog_name:
        catalog_name = os.getenv("DATABRICKS_CATALOG_NAME")
    if not bundle_suffix:
        bundle_suffix = os.getenv("DATABRICKS_BUNDLE_SUFFIX", "")

    if not catalog_name:
        raise ValueError("catalog_name must be provided or DATABRICKS_CATALOG_NAME must be set")

    if not bundle_suffix:
        logger.warning("No bundle suffix provided. Returning empty list for safety.")
        return []

    logger.info(f"Listing tables with suffix '{bundle_suffix}' in catalog '{catalog_name}'")

    matching_tables = []

    try:
        schemas_df = spark.sql(f"SHOW SCHEMAS IN {catalog_name}")
        schemas = [row.databaseName for row in schemas_df.collect()]

        logger.info(f"Scanning {len(schemas)} schemas in catalog '{catalog_name}'")

        for schema in schemas:
            try:
                tables_df = spark.sql(f"SHOW TABLES IN {catalog_name}.{schema}")
                tables = [row.tableName for row in tables_df.collect()]

                for table in tables:
                    if table.endswith(bundle_suffix):
                        full_table_name = f"{catalog_name}.{schema}.{table}"
                        matching_tables.append(full_table_name)
                        logger.info(f"Found: {full_table_name}")

            except Exception as e:
                logger.error(f"Error processing schema {schema}: {str(e)}")
                continue

    except Exception as e:
        logger.error(f"Error accessing catalog {catalog_name}: {str(e)}")
        raise

    logger.info(f"\n{'=' * 60}")
    logger.info(f"Summary for catalog '{catalog_name}' with suffix '{bundle_suffix}':")
    logger.info(f"Total matching tables found: {len(matching_tables)}")
    logger.info(f"{'=' * 60}\n")

    if matching_tables:
        logger.info("Matching tables:")
        for table in matching_tables:
            logger.info(f"  - {table}")
    else:
        logger.info("No matching tables found")

    return matching_tables


def drop_tables(table_list: List[str]) -> Dict[str, List[str]]:
    """
    Drop a list of tables one by one.

    @param table_list: List of fully qualified table names to drop
    @return: Dictionary with 'dropped' and 'failed' lists of table names
    """
    if not table_list:
        logger.warning("Empty table list provided. Nothing to drop.")
        return {"dropped": [], "failed": []}

    logger.info(f"Starting to drop {len(table_list)} tables")

    dropped_tables = []
    failed_tables = []

    for i, full_table_name in enumerate(table_list, 1):
        try:
            logger.info(f"[{i}/{len(table_list)}] Dropping table: {full_table_name}")
            spark.sql(f"DROP TABLE IF EXISTS {full_table_name}")
            dropped_tables.append(full_table_name)
            logger.info(f"✓ Successfully dropped: {full_table_name}")

        except Exception as e:
            logger.error(f"✗ Failed to drop table {full_table_name}: {str(e)}")
            failed_tables.append(full_table_name)

    logger.info(f"\n{'=' * 60}")
    logger.info(f"Drop operation summary:")
    logger.info(f"Successfully dropped: {len(dropped_tables)}")
    logger.info(f"Failed: {len(failed_tables)}")
    logger.info(f"{'=' * 60}\n")

    if dropped_tables:
        logger.info("Successfully dropped tables:")
        for table in dropped_tables:
            logger.info(f"  ✓ {table}")

    if failed_tables:
        logger.warning("Failed to drop tables:")
        for table in failed_tables:
            logger.warning(f"  ✗ {table}")

    return {
        "dropped": dropped_tables,
        "failed": failed_tables
    }


def main():
    tables_to_drop = list_tables_by_bundle_suffix(
        catalog_name="my_catalog",
        bundle_suffix="_dev"
    )
    drop_tables(tables_to_drop)


if __name__ == "__main__":
    main()

