"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import pytest
from unittest.mock import Mock, MagicMock, patch
import sys

sys.modules['logging_setup'] = MagicMock()
from map.pipeline_monitor.pipeline_monitor_scripts import cleanup_job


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
    monkeypatch.setitem(cleanup_job.__dict__, 'spark', mock_spark)


def test_list_tables_by_bundle_suffix_success(monkeypatch, mock_spark):
    """Test successfully listing tables with matching bundle suffix"""
    monkeypatch.setenv('DATABRICKS_CATALOG_NAME', 'test_catalog')
    monkeypatch.setenv('DATABRICKS_BUNDLE_SUFFIX', '_dev')

    mock_schema_row1 = Mock()
    mock_schema_row1.databaseName = 'x_ops_analytics'
    mock_schema_row2 = Mock()
    mock_schema_row2.databaseName = 'x_ops_ml'
    mock_schema_row3 = Mock()
    mock_schema_row3.databaseName = 'other_schema'

    mock_schemas_df = Mock()
    mock_schemas_df.collect.return_value = [
        mock_schema_row1,
        mock_schema_row2,
        mock_schema_row3
    ]

    mock_table_row1 = Mock()
    mock_table_row1.tableName = 'users_dev'
    mock_table_row2 = Mock()
    mock_table_row2.tableName = 'orders_prod'

    mock_tables_df1 = Mock()
    mock_tables_df1.collect.return_value = [mock_table_row1, mock_table_row2]

    mock_table_row3 = Mock()
    mock_table_row3.tableName = 'models_dev'

    mock_tables_df2 = Mock()
    mock_tables_df2.collect.return_value = [mock_table_row3]

    def sql_side_effect(query):
        if 'SHOW SCHEMAS' in query:
            return mock_schemas_df
        elif 'x_ops_analytics' in query:
            return mock_tables_df1
        elif 'x_ops_ml' in query:
            return mock_tables_df2
        return Mock()

    mock_spark.sql.side_effect = sql_side_effect
    inject_spark(monkeypatch, mock_spark)

    monkeypatch.setitem(cleanup_job.__dict__, 'logger', MagicMock())

    result = cleanup_job.list_tables_by_bundle_suffix()

    assert len(result) == 2
    assert 'test_catalog.x_ops_analytics.users_dev' in result
    assert 'test_catalog.x_ops_ml.models_dev' in result
    assert 'test_catalog.x_ops_analytics.orders_prod' not in result


def test_drop_tables_mixed_results(monkeypatch, mock_spark):
    """Test dropping tables with some successes and some failures"""
    table_list = [
        'catalog.schema.table1_dev',
        'catalog.schema.table2_dev',
        'catalog.schema.table3_dev'
    ]

    def sql_side_effect(query):
        if 'table3_dev' in query:
            raise Exception("Table does not exist")
        return Mock()

    mock_spark.sql.side_effect = sql_side_effect
    inject_spark(monkeypatch, mock_spark)

    monkeypatch.setitem(cleanup_job.__dict__, 'logger', MagicMock())

    result = cleanup_job.drop_tables(table_list)

    print(f"Result type: {type(result)}")
    print(f"Result value: {result}")

    assert result is not None, "drop_tables returned None"
    assert isinstance(result, dict), f"Expected dict, got {type(result)}"
    assert 'dropped' in result, "Result missing 'dropped' key"
    assert 'failed' in result, "Result missing 'failed' key"
    assert len(result['dropped']) == 2
    assert len(result['failed']) == 1
    assert 'catalog.schema.table1_dev' in result['dropped']
    assert 'catalog.schema.table2_dev' in result['dropped']
    assert 'catalog.schema.table3_dev' in result['failed']
    assert mock_spark.sql.call_count == 3
