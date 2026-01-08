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
from unittest.mock import Mock, patch, MagicMock, AsyncMock, mock_open
from map.pipeline_monitor.pipeline_monitor_scripts import table_monitoring_job

pytest_plugins = ('pytest_asyncio',)
sys.modules['logging_setup'] = MagicMock()
sys.modules['common_functions'] = MagicMock()


@pytest.fixture
def sample_config():
    """Sample configuration for testing."""
    return {
        "table_monitoring_output": "x_ops_raw_structured.shared_pipeline_monitoring",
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
                        "table": "test_table_1",
                        "exclude_plants": []
                    }
                ]
            },
            "MATDB": {
                "threshold_minutes": 120,
                "plant_id_column": "sap_plant_id",
                "tables": [
                    {
                        "table": "test_table_2",
                        "exclude_plants": [],
                        "threshold_minutes": 90,
                        "plant_thresholds": {"MdP": 1440}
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


@pytest.fixture
def mock_pyspark_functions():
    """Create comprehensive mock for PySpark functions (F)."""
    with patch('map.pipeline_monitor.pipeline_monitor_scripts.table_monitoring_job.F') as mock_F:
        # Mock column operations
        mock_col = MagicMock()
        mock_col.isin.return_value = MagicMock()
        mock_col.alias.return_value = MagicMock()
        mock_col.__ge__ = MagicMock(return_value=MagicMock())  # >= operator
        mock_F.col.return_value = mock_col

        mock_F.lit.return_value = MagicMock()
        mock_F.current_timestamp.return_value = MagicMock()
        mock_F.to_date.return_value = MagicMock()

        mock_max_col = MagicMock()
        mock_max_col.alias.return_value = MagicMock()
        mock_F.max.return_value = mock_max_col

        mock_when = MagicMock()
        mock_when.otherwise.return_value = MagicMock()
        mock_F.when.return_value = mock_when

        yield mock_F


@pytest.fixture
def mock_dataframe_chain():
    """Create a reusable mock DataFrame that supports method chaining."""
    mock_df = MagicMock()
    mock_df.filter.return_value = mock_df
    mock_df.select.return_value = mock_df
    mock_df.groupBy.return_value = mock_df
    mock_df.join.return_value = mock_df

    mock_write = MagicMock()
    mock_format = MagicMock()
    mock_mode = MagicMock()
    mock_option = MagicMock()

    mock_df.write = mock_write
    mock_write.format.return_value = mock_format
    mock_format.mode.return_value = mock_mode
    mock_mode.option.return_value = mock_option

    return mock_df


def inject_spark(monkeypatch, mock_spark):
    """Helper function to inject spark into module globals."""
    monkeypatch.setitem(table_monitoring_job.__dict__, 'spark', mock_spark)


def test_discover_tables_from_pattern_success(mock_spark, monkeypatch):
    """Test successful table pattern discovery."""
    inject_spark(monkeypatch, mock_spark)

    mock_table1 = MagicMock()
    mock_table1.name = "test_table_1"
    mock_table2 = MagicMock()
    mock_table2.name = "test_table_2"

    mock_spark.catalog.listTables.return_value = [mock_table1, mock_table2]

    result = table_monitoring_job.discover_tables_from_pattern("catalog.schema.test_*")

    assert len(result) == 2
    assert "catalog.schema.test_table_1" in result
    assert "catalog.schema.test_table_2" in result


def test_create_monitoring_table_success(mock_spark, monkeypatch):
    """Test successful creation of monitoring table."""
    inject_spark(monkeypatch, mock_spark)
    output_table = "test_catalog.test_schema.monitoring_table"

    table_monitoring_job.create_monitoring_table(output_table)

    mock_spark.sql.assert_called_once()
    sql_call_arg = mock_spark.sql.call_args[0][0]

    assert "CREATE TABLE IF NOT EXISTS" in sql_call_arg
    assert output_table in sql_call_arg
    assert "pipeline STRING" in sql_call_arg
    assert "plant_name STRING" in sql_call_arg


def test_fetch_latest_modification_times_success(
        mock_spark, mock_pyspark_functions, monkeypatch
):
    inject_spark(monkeypatch, mock_spark)

    mock_final_df = MagicMock(name="final_df")
    mock_df = MagicMock(name="df")

    mock_df.filter.return_value = mock_df
    mock_df.select.return_value = mock_df
    mock_df.groupBy.return_value = mock_df
    mock_df.agg.return_value = mock_final_df

    mock_spark.read.table.return_value = mock_df

    mock_spark.createDataFrame.return_value = mock_final_df

    result = table_monitoring_job.fetch_latest_modification_times(
        table_name="test_table",
        plant_id_list=["0850", "6580"],
        plant_id_column="sap_plant_id",
        timestamp_column="created_date"
    )

    assert result is mock_final_df
    mock_spark.read.table.assert_called_once_with("test_table")


@patch("map.pipeline_monitor.pipeline_monitor_scripts.table_monitoring_job.normalize_pipeline_config")
@patch("map.pipeline_monitor.pipeline_monitor_scripts.table_monitoring_job.process_single_table")
@patch("map.pipeline_monitor.pipeline_monitor_scripts.table_monitoring_job.filter_pipelines")
@patch("map.pipeline_monitor.pipeline_monitor_scripts.table_monitoring_job.fetch_latest_modification_times")
def test_process_pipeline_monitoring_data_success(mock_fetch, mock_filter, mock_process_single, mock_normalize,
                                                  mock_spark, monkeypatch,sample_config):
    inject_spark(monkeypatch, mock_spark)

    output_table = "test_catalog.test_schema.monitoring_table"

    mock_filter.return_value = {
        "pipeline1": {
            "mode": "parallel"
        }
    }

    mock_normalize.return_value = (
        "sap_plant_id",
        60,
        "event_ts",
        [
            {"table": "table1"},
            {"table": "table2"},
        ]
    )

    mock_spark.createDataFrame.return_value = MagicMock()

    table_monitoring_job.process_pipeline_monitoring_data(sample_config, output_table)

    mock_filter.assert_called_once()
    mock_normalize.assert_called_once()
    assert mock_process_single.call_count == 2


@patch('map.pipeline_monitor.pipeline_monitor_scripts.table_monitoring_job.process_pipeline_monitoring_data')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.table_monitoring_job.create_monitoring_table')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.table_monitoring_job.get_output_table_name')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.table_monitoring_job.load_config')
def test_main_success(
        mock_load_config, mock_get_table, mock_create, mock_process, sample_config
):
    """Test successful execution of main function."""
    mock_load_config.return_value = sample_config
    mock_get_table.return_value = "test_catalog.test_schema.monitoring_table"

    table_monitoring_job.main()

    mock_load_config.assert_called_once()
    mock_get_table.assert_called_once_with(sample_config, config_key="table_monitoring_output")
    mock_create.assert_called_once_with("test_catalog.test_schema.monitoring_table")
    mock_process.assert_called_once_with(
        sample_config, "test_catalog.test_schema.monitoring_table"
    )
