"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import pytest
from unittest.mock import MagicMock, patch
import sys
from datetime import datetime
from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, LongType

sys.modules['logging_setup'] = MagicMock()
sys.modules['common_functions'] = MagicMock()

from map.pipeline_monitor.pipeline_monitor_scripts import table_size_collector


@pytest.fixture
def mock_spark():
    """Create a mock spark object that mimics Databricks spark."""
    spark_mock = MagicMock()
    spark_mock.sql = MagicMock()
    spark_mock.read.table = MagicMock()
    spark_mock.createDataFrame = MagicMock()
    return spark_mock


def inject_spark(monkeypatch, mock_spark):
    """Helper function to inject spark into module globals."""
    monkeypatch.setitem(table_size_collector.__dict__, 'spark', mock_spark)


def test_get_table_list(monkeypatch, mock_spark):
    """Test retrieving list of tables for specified catalogs."""
    inject_spark(monkeypatch, mock_spark)
    mock_df = MagicMock()
    mock_spark.sql.return_value = mock_df

    catalogs = ['catalog1', 'catalog2']
    result = table_size_collector.get_table_list(catalogs)

    assert mock_spark.sql.called
    call_args = mock_spark.sql.call_args[0][0]
    assert "'catalog1'" in call_args
    assert "'catalog2'" in call_args
    assert "system.information_schema.tables" in call_args
    assert result == mock_df


def test_get_table_size(monkeypatch, mock_spark):
    """Test retrieving size information for a specific table."""
    inject_spark(monkeypatch, mock_spark)

    mock_df = MagicMock()
    mock_df.collect.return_value = [{'sizeInBytes': 1073741824}]
    mock_spark.sql.return_value = mock_df

    result = table_size_collector.get_table_size('catalog.schema.table')

    mock_spark.sql.assert_called_once_with("DESCRIBE DETAIL catalog.schema.table")
    assert result[0] == 1073741824
    assert result[1] == 1.0
    assert result[2] == 1024.0


# def test_get_table_size_with_none(monkeypatch, mock_spark):
#     """Test get_table_size when size is None or zero."""
#     inject_spark(monkeypatch, mock_spark)
#
#     mock_df = MagicMock()
#     mock_df.collect.return_value = [{'sizeInBytes': None}]
#     mock_spark.sql.return_value = mock_df
#
#     result = table_size_collector.get_table_size('catalog.schema.table')
#
#     assert result == (None, None, None)
#
#
# def test_get_table_size_with_exception(monkeypatch, mock_spark):
#     """Test get_table_size handles exceptions gracefully."""
#     inject_spark(monkeypatch, mock_spark)
#
#     mock_spark.sql.side_effect = Exception("Table not found")
#
#     result = table_size_collector.get_table_size('catalog.schema.nonexistent')
#
#     assert result == (None, None, None)
#
#
# def test_get_schema():
#     """Test schema definition returns correct StructType."""
#     schema = table_size_collector.get_schema()
#
#     assert isinstance(schema, StructType)
#     assert len(schema.fields) == 8
#     assert schema.fields[0].name == "table_catalog"
#     assert schema.fields[4].name == "sizeInBytes"
#     assert isinstance(schema.fields[4].dataType, LongType)
#
#
# def test_process_and_append_tables(monkeypatch, mock_spark):
#     """Test processing tables in batches and appending to output table."""
#     inject_spark(monkeypatch, mock_spark)
#
#     # Mock tables DataFrame
#     mock_tables_df = MagicMock()
#     mock_tables_df.collect.return_value = [
#         Row(table_catalog='cat1', table_schema='schema1', table_name='table1', table_type='TABLE'),
#         Row(table_catalog='cat1', table_schema='schema1', table_name='view1', table_type='VIEW'),
#         Row(table_catalog='cat1', table_schema='schema1', table_name='table2', table_type='TABLE'),
#     ]
#
#     # Mock get_table_size results
#     with patch.object(table_size_collector, 'get_table_size') as mock_get_size:
#         mock_get_size.return_value = (1024, 0.001, 0.001024)
#
#         # Mock createDataFrame and write chain
#         mock_batch_df = MagicMock()
#         mock_write = MagicMock()
#         mock_format = MagicMock()
#         mock_mode = MagicMock()
#
#         mock_spark.createDataFrame.return_value = mock_batch_df
#         mock_batch_df.write = mock_write
#         mock_write.format.return_value = mock_format
#         mock_format.mode.return_value = mock_mode
#
#         # Call the function
#         table_size_collector.process_and_append_tables(
#             mock_tables_df,
#             'output.schema.table',
#             batch_size=2
#         )
#
#         # Assertions
#         assert mock_get_size.call_count == 2  # Only 2 tables, 1 view skipped
#         mock_spark.createDataFrame.assert_called()
#         mock_mode.saveAsTable.assert_called_with('output.schema.table')
#
#
# def test_main(monkeypatch, mock_spark):
#     """Test main function orchestrates the entire workflow."""
#     inject_spark(monkeypatch, mock_spark)
#
#     # Mock config loading
#     mock_config = {
#         'DataVolumeFetcher': {
#             'catalogs': ['catalog1', 'catalog2']
#         }
#     }
#
#     with patch.object(table_size_collector, 'load_config') as mock_load_config, \
#             patch.object(table_size_collector, 'get_output_table_name') as mock_get_output, \
#             patch.object(table_size_collector, 'get_table_list') as mock_get_list, \
#             patch.object(table_size_collector, 'process_and_append_tables') as mock_process:
#         mock_load_config.return_value = mock_config
#         mock_get_output.return_value = 'output.schema.table_sizes'
#         mock_get_list.return_value = MagicMock()
#
#         # Call main
#         table_size_collector.main()
#
#         # Assertions
#         mock_load_config.assert_called_once_with("data_volume_fetcher.yml")
#         mock_get_output.assert_called_once()
#         mock_get_list.assert_called_once_with(['catalog1', 'catalog2'])
#         mock_process.assert_called_once()
