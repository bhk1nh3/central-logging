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
# from datetime import datetime
# from pyspark.sql import Row
# from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, LongType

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

