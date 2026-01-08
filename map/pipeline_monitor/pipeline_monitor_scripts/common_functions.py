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
from table_monitoring_job import discover_tables_from_pattern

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
    if catalog:
        logger.info(f"Catalog used from env: {catalog}")
    else:
        logger.error("DATABRICKS_CATALOG_NAME not set.")

    if output_table_str:
        output_table = f"{catalog}.{output_table_str}"
    elif config_key:
        table_str = config.get(config_key)
        if not table_str:
            logger.error(f"Configuration key '{config_key}' not found")
            raise ValueError(f"Configuration key '{config_key}' not found")
        output_table = f"{catalog}.{table_str}"
    else:
        logger.error("Either config_key or output_table_str must be provided")
        raise ValueError("Either config_key or output_table_str must be provided")

    return output_table


def normalize_pipeline_config(pipeline_data: dict) -> Tuple[str, int, str, List[Dict]]:
    """
    Normalize pipeline configuration by applying defaults and expanding table name patterns into explicit table entries.

    @param pipeline_data: Raw pipeline configuration dictionary.
    @return: Tuple containing:
             - plant_id_column (str): Plant ID column name.
             - threshold_minutes (int): Threshold in minutes.
             - timestamp_column (str): Partitioned date column.
             - table_config_list (List[Dict]): Expanded table-level configurations with fully qualified table names.
    """
    if isinstance(pipeline_data, list):
        base, tables = {}, pipeline_data
    else:
        base = pipeline_data or {}
        tables = (
            [base] if "table" in base or "topic" in base
            else base.get("topics") or base.get("tables") or base.get("items", [])
        )

    plant_id_column = base.get("plant_id_column", "sap_plant_id")
    threshold_minutes = base.get("threshold_minutes", 60)
    timestamp_column = base.get("partitioned_date_column")

    normalized = []
    for cfg in tables:
        name = cfg.get("table")
        if name and ("*" in name or name.endswith("$")):
            normalized += [
                {**cfg, "table": t}
                for t in discover_tables_from_pattern(name, cfg.get("exclude_tables", []))
            ]
        else:
            normalized.append(cfg)

    return plant_id_column, threshold_minutes, timestamp_column, normalized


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
