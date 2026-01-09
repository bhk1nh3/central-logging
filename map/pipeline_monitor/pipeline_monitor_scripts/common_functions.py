"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import os
import sys
import yaml
from typing import Dict, Any, Set, Tuple, List
from logging_setup import setup_logging

logger = setup_logging()


def load_config(filename: str = "table_topic_config.yml") -> Dict[str, Any]:
    """
    Load the configuration from a YAML file.

    @param filename: Name of the YAML configuration file (default: 'table_topic_config.yml').
    @return: Dictionary containing the configuration.
    """
    logger.info(f"Loading configuration from {filename}")
    parent_dir = os.path.dirname(os.getcwd())
    yaml_path = os.path.join(parent_dir, "config", filename)
    with open(yaml_path, "r") as f:
        config = yaml.safe_load(f)
    return config


def get_output_table_name(config: Dict[str, Any], config_key: str = None, output_table_str: str = None) -> str:
    """
    Build the fully qualified output table name using catalog and configuration.

    @param config: Dictionary containing the configuration.
    @param config_key: Optional key in config to retrieve table name.
    @param output_table_str: Optional direct table string (schema.table format).
    @return: Fully qualified Delta table name as a string.
    """
    catalog = os.getenv("DATABRICKS_CATALOG_NAME")
    bundle = os.getenv("DATABRICKS_BUNDLE_SUFFIX", "")

    if not catalog:
        logger.error("DATABRICKS_CATALOG_NAME not set.")
        raise ValueError("DATABRICKS_CATALOG_NAME not set.")

    logger.info(f"Catalog used from env: {catalog}, Bundle suffix: '{bundle}'")

    if output_table_str:
        parts = output_table_str.split(".")
        if len(parts) == 2:
            schema, table = parts
            output_table = f"{catalog}.{schema}.{table}{bundle}"
        else:
            logger.error(f"output_table_str must be in 'schema.table' format, got: {output_table_str}")
            raise ValueError(f"output_table_str must be in 'schema.table' format")

    elif config_key:
        table_str = config.get(config_key)
        if not table_str:
            logger.error(f"Configuration key '{config_key}' not found")
            raise ValueError(f"Configuration key '{config_key}' not found")

        parts = table_str.split(".")
        if len(parts) == 2:
            schema, table = parts
            output_table = f"{catalog}.{schema}.{table}{bundle}"
        else:
            logger.error(f"table_str must be in 'schema.table' format, got: {table_str}")
            raise ValueError(f"table_str must be in 'schema.table' format")
    else:
        logger.error("Either config_key or output_table_str must be provided")
        raise ValueError("Either config_key or output_table_str must be provided")

    logger.info(f"Full output table name: {output_table}")
    return output_table


def normalize_pipeline_config(pipeline_data: dict) -> list:
    """
    Normalize pipeline configuration to extract table configs.
    Supports three formats:
    1. Direct config with 'table'/'topic' key: {table: "...", topic: "...", exclude_plants: [...]}
    2. Config with 'tables' list: {plant_id_column: "...", tables: [{table: "...", topic: "..."}, ...]}
    3. Legacy 'items' list: {plant_id_column: "...", items: [{table: "...", topic: "..."}, ...]}

    @param pipeline_data: Pipeline configuration dictionary or list.
    @return: List of table/topic configuration dictionaries
    """
    if isinstance(pipeline_data, list):
        return pipeline_data
    if isinstance(pipeline_data, dict):
        if "table" in pipeline_data or "topic" in pipeline_data:
            return [pipeline_data]
        else:
            return pipeline_data.get("topics", pipeline_data.get("tables", pipeline_data.get("items", [])))

    return []


def parse_include_exclude() -> Tuple[Set[str], Set[str]]:
    """
    Parse INCLUDE and EXCLUDE pipelines from job parameters.

    @return: Tuple containing sets of included and excluded pipeline names.
    """
    include = set()
    exclude = set()

    for arg in sys.argv[1:]:
        if "=" not in arg:
            continue
        key, value = arg.split("=", 1)
        value = value.strip().upper()
        if key.upper() == "INCLUDE":
            include = {v.strip() for v in value.split(",") if v.strip()}
        elif key.upper() == "EXCLUDE":
            exclude = {v.strip() for v in value.split(",") if v.strip()}

    logger.info(f"Parsed INCLUDE={include}, EXCLUDE={exclude}")
    return include, exclude


def filter_pipelines(all_pipelines: dict) -> dict:
    """
    Filter pipelines based on INCLUDE and EXCLUDE parameters.

    @param all_pipelines: Dictionary of all pipelines from config.
    @return: Dictionary of pipelines selected to run after filtering.
    """
    include, exclude = parse_include_exclude()
    logger.info(f"Filtering pipelines with INCLUDE={include} and EXCLUDE={exclude}")

    if exclude == {"ALL"} and not include:
        logger.error("Invalid parameters: EXCLUDE=ALL without INCLUDE")
        raise ValueError("EXCLUDE=ALL requires INCLUDE to be set")

    # If EXCLUDE=ALL, run only pipelines explicitly listed in INCLUDE
    if "ALL" in exclude:
        pipelines = {k: v for k, v in all_pipelines.items() if k.upper() in include}

    # If INCLUDE=ALL, run all pipelines except those listed in EXCLUDE
    elif "ALL" in include:
        pipelines = {k: v for k, v in all_pipelines.items() if k.upper() not in exclude}

    # If specific pipelines are included, run only those
    elif include:
        pipelines = {k: v for k, v in all_pipelines.items() if k.upper() in include}

    # If no INCLUDE or EXCLUDE is provided, run all pipelines
    else:
        pipelines = all_pipelines

    if not pipelines:
        logger.error("No pipelines selected after INCLUDE / EXCLUDE filtering")
        raise ValueError("No pipelines selected after INCLUDE/EXCLUDE filtering")

    logger.info(f"Final pipelines to run: {list(pipelines.keys())}")
    return pipelines
