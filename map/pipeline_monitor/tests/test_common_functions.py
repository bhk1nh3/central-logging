"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import pytest
import os
import sys
from unittest.mock import MagicMock, patch, mock_open

pytest_plugins = ('pytest_asyncio',)
sys.modules['logging_setup'] = MagicMock()

from map.pipeline_monitor.pipeline_monitor_scripts.common_functions import (
    load_config,
    get_output_table_name,
    normalize_pipeline_config,
    parse_include_exclude,
    filter_pipelines
)


def test_load_config_success():
    """Test YAML configuration loading."""
    mock_yaml = """
kafka_monitoring_output: x_ops_raw_structured.kafka_metrics
kafka_cluster_id: "lkc-rzkm91"
api_url: "https://api.telemetry.confluent.cloud/v2/metrics/cloud/query"
batch_size: 10
metrics:
  incoming_rate: "io.confluent.kafka.server/received_bytes"
plants:
  AnP: "prodanpae"
pipelines:
  MWS:
    topics:
      - name: "test.topic"
"""
    with patch('builtins.open', mock_open(read_data=mock_yaml)), \
         patch('os.getcwd', return_value='/current/dir'), \
         patch('os.path.dirname', return_value='/parent/dir'):
        cfg = load_config("topics.yml")
        assert cfg["kafka_monitoring_output"] == "x_ops_raw_structured.kafka_metrics"
        assert cfg["kafka_cluster_id"] == "lkc-rzkm91"
        assert "metrics" in cfg
        assert "plants" in cfg


def test_get_output_table_name_missing_catalog():
    """Test missing DATABRICKS_CATALOG_NAME."""

    with patch.dict(os.environ, {}, clear=True):
        config = {
            "kafka_monitoring_output": "schema.table_name"
        }

        with pytest.raises(ValueError):
            get_output_table_name(
                config,
                config_key="kafka_monitoring_output"
            )

def test_get_output_table_name_invalid_format():
    """Test invalid schema.table format."""

    with patch.dict(
        os.environ,
        {"DATABRICKS_CATALOG_NAME": "catalog"}
    ):
        config = {
            "kafka_monitoring_output": "invalidtablename"
        }

        with pytest.raises(ValueError):
            get_output_table_name(
                config,
                config_key="kafka_monitoring_output"
            )

def test_get_output_table_name_with_config_key():
    """Test output table name generation using config key."""
    with patch.dict(os.environ, {"DATABRICKS_CATALOG_NAME": "test_catalog", "DATABRICKS_BUNDLE_SUFFIX":"test_bundle"}):
        config = {"kafka_monitoring_output": "schema.table_name"}
        result = get_output_table_name(config, config_key="kafka_monitoring_output")
        assert result == "test_catalog.schema.table_nametest_bundle"


def test_normalize_pipeline_config_dict_with_tables():
    """Test normalizing pipeline config when input is dict with 'tables' key."""
    pipeline_data = {
        "plant_id_column": "sap_plant_id",
        "tables": [
            {"table": "table1", "topic": "topic1"},
            {"table": "table2", "topic": "topic2"}
        ]
    }
    result = normalize_pipeline_config(pipeline_data)
    assert len(result) == 2
    assert result[0]["table"] == "table1"



def test_parse_include_exclude_include_only():
    """Test parsing INCLUDE parameter only."""
    with patch('sys.argv', ['script.py', 'INCLUDE=MWS,MATDB']):
        include, exclude = parse_include_exclude()
        assert include == {"MWS", "MATDB"}
        assert exclude == set()


def test_filter_pipelines_no_filters():
    """Test filtering pipelines with no INCLUDE/EXCLUDE (all pipelines should run)."""
    all_pipelines = {
        "MWS": {"config": "data1"},
        "MATDB": {"config": "data2"},
        "TEST": {"config": "data3"}
    }
    with patch('sys.argv', ['script.py']):
        result = filter_pipelines(all_pipelines)
        assert len(result) == 3
        assert result == all_pipelines

def test_filter_pipelines_include_all():
    all_pipelines = {
        "MWS": {},
        "MATDB": {},
        "TEST": {}
    }

    with patch(
        "sys.argv",
        ["script.py", "INCLUDE=ALL", "EXCLUDE=TEST"]
    ):
        result = filter_pipelines(
            all_pipelines
        )

        assert "MWS" in result
        assert "MATDB" in result
        assert "TEST" not in result