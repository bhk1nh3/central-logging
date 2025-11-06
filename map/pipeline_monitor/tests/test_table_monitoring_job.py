"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import pytest
import os
import yaml
from unittest.mock import patch, MagicMock, mock_open
from datetime import datetime, timedelta

# Import the module
from map.pipeline_monitor.pipeline_monitor_scripts import table_monitoring_job


@pytest.fixture
def sample_config():
    """Sample configuration for testing."""
    return {
        "OUTPUT_TABLE": "x_ops_raw_structured.shared_pipeline_monitoring",
        "plants": {
            "AnP": {"sap_plant_id": "0850"},
            "HtvP": {"sap_plant_id": "6580"},
            "MdP": {"sap_plant_id": "9650"}
        },
        "pipelines": {
            "MWS": {
                "threshold_minutes": 60,
                "tables": [
                    {
                        "name": "test_table_1",
                        "exclude_plants": []
                    }
                ]
            },
            "MATDB": {
                "threshold_minutes": 120,
                "plant_id_column": "sap_plant_id",
                "tables": [
                    {
                        "name": "test_table_2",
                        "exclude_plants": [],
                        "threshold_minutes": 90,
                        "plant_thresholds": {
                            "MdP": 1440
                        }
                    }
                ]
            }
        }
    }


@pytest.fixture
def mock_spark():
    """Create a mock spark object that mimics Databricks spark."""
    spark_mock = MagicMock()
    spark_mock.sql = MagicMock()
    spark_mock.read.table = MagicMock()
    spark_mock.createDataFrame = MagicMock()
    return spark_mock


def test_load_pipeline_config_success():
    """Test successful loading of YAML configuration."""
    yaml_content = """
OUTPUT_TABLE: x_ops_raw_structured.shared_pipeline_monitoring
plants:
  AnP:
    sap_plant_id: "0850"
  HtvP:
    sap_plant_id: "6580"
pipelines:
  MWS:
    tables:
      - name: "test_table"
        exclude_plants: []
"""
    with patch("builtins.open", mock_open(read_data=yaml_content)):
        with patch("os.path.dirname", return_value="/parent/dir"):
            with patch("os.getcwd", return_value="/current/dir"):
                config = table_monitoring_job.load_pipeline_config("plant_config.yml")

                assert config["OUTPUT_TABLE"] == "x_ops_raw_structured.shared_pipeline_monitoring"
                assert "AnP" in config["plants"]
                assert config["plants"]["AnP"]["sap_plant_id"] == "0850"
                assert "MWS" in config["pipelines"]


def test_get_output_table_name_success(sample_config):
    """Test successful generation of output table name."""
    with patch.dict(os.environ, {"DATABRICKS_CATALOG_NAME": "production_catalog"}):
        table_name = table_monitoring_job.get_output_table_name(sample_config)

        assert table_name == "production_catalog.x_ops_raw_structured.shared_pipeline_monitoring"
        assert "production_catalog" in table_name