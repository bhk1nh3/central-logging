"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import pytest
import sys
from unittest.mock import Mock, patch, MagicMock
from datetime import date, timedelta, datetime
from concurrent.futures import Future
from pyspark.sql.types import (
    StructType, StructField, StringType, DateType, IntegerType,
    DoubleType, TimestampType, ArrayType
)

sys.modules['logging_setup'] = MagicMock()
sys.modules['common_functions'] = MagicMock()

# Mock delta-spark dependency for CI/unit tests
mock_delta_table_cls = MagicMock()
mock_delta_tables = MagicMock()
mock_delta_tables.DeltaTable = mock_delta_table_cls

sys.modules['delta'] = MagicMock()
sys.modules['delta.tables'] = mock_delta_tables

from map.pipeline_monitor.pipeline_monitor_scripts import data_completeness_monitoring_mws
@pytest.fixture
def sample_config():
    """Sample configuration for MWS testing."""
    return {
        "MWS_AGGREGATED_OUTPUT_TABLE": "test_catalog.test_schema.mws_agg_table",
        "MWS_DETAILS_OUTPUT_TABLE": "test_catalog.test_schema.mws_details_table",
        "plants": {
            "AnP": {"sap_plant_id": "0850"},
            "HtvP": {"sap_plant_id": "6580"},
            "MdP": {"sap_plant_id": "9650"}
        },
        "pipelines": {
            "MWS": {
                "partition_type": "daily",
                "pipeline_process_timestamp_column": "pipeline_process_date",
                "partition_column": "pipeline_process_date",
                "kafka_partition_column": "kafka_partition",
                "kafka_offset_column": "kafka_offset",
                "tables": [
                    {"name": "catalog.schema.mws_table_1"}
                ]
            }
        }
    }

@pytest.fixture
def mock_spark():
    """Create a mock spark object that mimics Databricks spark."""
    spark_mock = MagicMock()
    spark_mock.sql = MagicMock()
    spark_mock.table = MagicMock()
    spark_mock.read.table = MagicMock()
    spark_mock.createDataFrame = MagicMock()
    spark_mock.catalog.tableExists = MagicMock(return_value=True)
    spark_mock.range = MagicMock()
    spark_mock.conf.set = MagicMock()
    return spark_mock
@pytest.fixture
def mock_pyspark_functions():
    """Create comprehensive mock for PySpark functions (F) and Window."""
    with patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.F') as mock_F, \
            patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.Window') as mock_Window:

        mock_col = MagicMock()
        mock_col.isin.return_value = MagicMock()
        mock_col.alias.return_value = MagicMock()
        mock_col.cast.return_value = MagicMock()
        mock_col.between.return_value = MagicMock()
        mock_col.isNull.return_value = MagicMock()
        mock_col.isNotNull.return_value = MagicMock()
        mock_col.__ge__ = MagicMock(return_value=MagicMock())
        mock_col.__gt__ = MagicMock(return_value=MagicMock())
        mock_col.__ne__ = MagicMock(return_value=MagicMock())
        mock_col.__eq__ = MagicMock(return_value=MagicMock())
        mock_col.__add__ = MagicMock(return_value=MagicMock())
        mock_col.__sub__ = MagicMock(return_value=MagicMock())
        mock_col.__mul__ = MagicMock(return_value=MagicMock())
        mock_col.__truediv__ = MagicMock(return_value=MagicMock())
        mock_F.col.return_value = mock_col

        mock_F.lit.return_value = MagicMock()
        mock_F.current_timestamp.return_value = MagicMock()
        mock_F.to_date.return_value = MagicMock()
        mock_F.broadcast.return_value = MagicMock()
        mock_F.create_map.return_value = MagicMock()
        mock_F.coalesce.return_value = MagicMock()
        mock_F.explode.return_value = MagicMock()
        mock_F.sequence.return_value = MagicMock()
        mock_F.array.return_value = MagicMock()
        mock_F.array_except.return_value = MagicMock()
        mock_F.size.return_value = MagicMock()
        mock_F.round.return_value = MagicMock()
        mock_F.collect_set.return_value = MagicMock()
        mock_F.countDistinct.return_value = MagicMock()

        # Mock lag().over() chain
        mock_lag_col = MagicMock()
        mock_lag_col.over.return_value = MagicMock()
        mock_F.lag.return_value = mock_lag_col

        mock_max_col = MagicMock()
        mock_max_col.alias.return_value = MagicMock()
        mock_F.max.return_value = mock_max_col
        mock_F.min.return_value = MagicMock()

        mock_when = MagicMock()
        mock_when.otherwise.return_value = MagicMock()
        mock_F.when.return_value = mock_when

        # Mock Window.partitionBy().orderBy() chain
        mock_window_spec = MagicMock()
        mock_Window.partitionBy.return_value = mock_window_spec
        mock_window_spec.orderBy.return_value = mock_window_spec

        yield mock_F

@pytest.fixture
def mock_dataframe_chain():
    """Create a reusable mock DataFrame that supports method chaining for MWS pipeline."""
    mock_df = MagicMock()
    mock_df.filter.return_value = mock_df
    mock_df.select.return_value = mock_df
    mock_df.groupBy.return_value = mock_df
    mock_df.agg.return_value = mock_df
    mock_df.join.return_value = mock_df
    mock_df.withColumn.return_value = mock_df
    mock_df.dropDuplicates.return_value = mock_df
    mock_df.cache.return_value = mock_df
    mock_df.unionByName.return_value = mock_df
    mock_df.drop.return_value = mock_df
    mock_df.crossJoin.return_value = mock_df
    mock_df.distinct.return_value = mock_df
    mock_df.columns = ["pipeline_process_date", "kafka_partition", "kafka_offset"]
    mock_df.dtypes = [("pipeline_process_date", "date")]
    mock_df.limit.return_value = mock_df
    mock_df.count.return_value = 1

    mock_write = MagicMock()
    mock_format = MagicMock()
    mock_mode = MagicMock()
    mock_df.write = mock_write
    mock_write.format.return_value = mock_format
    mock_format.mode.return_value = mock_mode
    mock_mode.saveAsTable = MagicMock()

    return mock_df
def inject_spark(monkeypatch, mock_spark):
    """Helper function to inject spark into module globals."""
    monkeypatch.setitem(data_completeness_monitoring_mws.__dict__, 'spark', mock_spark)

def test_get_schemas_returns_three_schemas():
    """Test that get_schemas returns a tuple of three StructType schemas."""
    agg_schema, details_schema, full_missing_schema = data_completeness_monitoring_mws.get_schemas()

    assert isinstance(agg_schema, StructType)
    assert isinstance(details_schema, StructType)
    assert isinstance(full_missing_schema, StructType)
def test_get_schemas_aggregated_has_mws_fields():
    """Test that MWS aggregated schema has MWS-specific fields (no plant columns)."""
    agg_schema, _, _ = data_completeness_monitoring_mws.get_schemas()
    field_names = [f.name for f in agg_schema.fields]

    expected_fields = [
        "pipeline", "table_name", "pipeline_process_date",
        "kafka_partition", "actual_kafka_offsets_count",
        "missing_kafka_offsets_count", "completeness_percentage",
        "insert_timestamp"
    ]
    for field in expected_fields:
        assert field in field_names, f"Field '{field}' missing from MWS aggregated schema"

    # MWS schema should NOT have plant-specific fields
    assert "plant_name" not in field_names
    assert "sap_plant_id" not in field_names
def test_get_schemas_details_has_mws_fields():
    """Test that MWS details schema has expected columns."""
    _, details_schema, _ = data_completeness_monitoring_mws.get_schemas()
    field_names = [f.name for f in details_schema.fields]

    expected_fields = [
        "pipeline", "table_name", "pipeline_process_date",
        "kafka_partition", "missing_kafka_offsets", "insert_timestamp"
    ]
    for field in expected_fields:
        assert field in field_names, f"Field '{field}' missing from MWS details schema"
def test_get_schemas_full_missing_has_expected_fields():
    """Test that full_day_missing schema contains expected columns."""
    _, _, full_missing_schema = data_completeness_monitoring_mws.get_schemas()
    field_names = [f.name for f in full_missing_schema.fields]

    expected_fields = [
        "pipeline_process_date", "kafka_partition",
        "actual_count", "missing_count", "missing_offsets",
        "completeness_percentage"
    ]
    for field in expected_fields:
        assert field in field_names, f"Field '{field}' missing from MWS full_missing schema"

# Tests: schema_to_sql
def test_schema_to_sql_basic():
    """Test basic schema to SQL conversion."""
    schema = StructType([
        StructField("name", StringType(), True, {"comment": "Pipeline name"}),
        StructField("count", IntegerType(), True, {})
    ])

    result = data_completeness_monitoring_mws.schema_to_sql(schema)

    assert "name STRING COMMENT 'Pipeline name'" in result
    assert "count INT" in result
def test_schema_to_sql_array_type():
    """Test schema to SQL conversion with ArrayType."""
    schema = StructType([
        StructField("offsets", ArrayType(IntegerType()), True, {"comment": "Missing offsets"})
    ])

    result = data_completeness_monitoring_mws.schema_to_sql(schema)
    # ArrayType maps to STRING in the type_mapping (fallback)
    assert "offsets" in result
    assert "COMMENT 'Missing offsets'" in result
def test_schema_to_sql_no_comment():
    """Test that fields without comments omit COMMENT clause."""
    schema = StructType([
        StructField("col_no_comment", DoubleType(), True, {})
    ])

    result = data_completeness_monitoring_mws.schema_to_sql(schema)

    assert "COMMENT" not in result
    assert "col_no_comment DOUBLE" in result

# Tests: create_monitoring_tables
def test_create_monitoring_tables_success(mock_spark, monkeypatch):
    """Test successful creation of both MWS monitoring tables."""
    inject_spark(monkeypatch, mock_spark)

    aggregated_table = "test_catalog.test_schema.mws_agg_table"
    details_table = "test_catalog.test_schema.mws_details_table"

    data_completeness_monitoring_mws.create_monitoring_tables(
        aggregated_table, details_table
    )

    assert mock_spark.sql.call_count == 2

    first_call = mock_spark.sql.call_args_list[0][0][0]
    second_call = mock_spark.sql.call_args_list[1][0][0]

    assert "CREATE TABLE IF NOT EXISTS" in first_call
    assert aggregated_table in first_call
    assert "CREATE TABLE IF NOT EXISTS" in second_call
    assert details_table in second_call
def test_create_monitoring_tables_uses_delta_and_partitions(mock_spark, monkeypatch):
    """Test that created tables use DELTA format and are partitioned."""
    inject_spark(monkeypatch, mock_spark)

    data_completeness_monitoring_mws.create_monitoring_tables(
        "cat.schema.mws_agg", "cat.schema.mws_details"
    )

    for call in mock_spark.sql.call_args_list:
        sql_stmt = call[0][0]
        assert "USING DELTA" in sql_stmt
        assert "PARTITIONED BY" in sql_stmt

def test_create_monitoring_tables_no_spark_param(mock_spark, monkeypatch):
    """Test that create_monitoring_tables uses global spark (no spark parameter)."""
    inject_spark(monkeypatch, mock_spark)

    # MWS version takes only 2 params (no spark param unlike base module)
    data_completeness_monitoring_mws.create_monitoring_tables(
        "cat.schema.agg", "cat.schema.det"
    )

    mock_spark.sql.assert_called()

# Tests: apply_date_filter
def test_apply_date_filter_timestamp_column(mock_dataframe_chain, mock_pyspark_functions):
    """Test date filter with timestamp column type."""
    mock_dataframe_chain.dtypes = [("process_date", "timestamp")]

    result_df, start_date, end_date = data_completeness_monitoring_mws.apply_date_filter(
        mock_dataframe_chain, "process_date", "daily", "MWS", lookback_days=2
    )

    assert start_date is not None
    assert end_date is not None
    mock_dataframe_chain.filter.assert_called()

def test_apply_date_filter_date_column(mock_dataframe_chain, mock_pyspark_functions):
    """Test date filter with date column type."""
    mock_dataframe_chain.dtypes = [("process_date", "date")]

    result_df, start_date, end_date = data_completeness_monitoring_mws.apply_date_filter(
        mock_dataframe_chain, "process_date", "daily", "MWS", lookback_days=2
    )

    today = date.today()
    expected_end = today - timedelta(days=1)
    expected_start = expected_end - timedelta(days=1)

    assert start_date == expected_start
    assert end_date == expected_end
    mock_dataframe_chain.filter.assert_called()

def test_apply_date_filter_string_daily(mock_dataframe_chain, mock_pyspark_functions):
    """Test date filter with string column and daily granularity."""
    mock_dataframe_chain.dtypes = [("process_date", "string")]

    result_df, start_date, end_date = data_completeness_monitoring_mws.apply_date_filter(
        mock_dataframe_chain, "process_date", "daily", "MWS", lookback_days=2
    )

    assert start_date is not None
    assert end_date is not None
    mock_dataframe_chain.filter.assert_called()

def test_apply_date_filter_string_monthly(mock_dataframe_chain, mock_pyspark_functions):
    """Test date filter with string column and monthly granularity."""
    mock_dataframe_chain.dtypes = [("process_date", "string")]

    result_df, start_date, end_date = data_completeness_monitoring_mws.apply_date_filter(
        mock_dataframe_chain, "process_date", "monthly", "MWS", lookback_days=2
    )

    assert start_date is not None
    assert end_date is not None

def test_apply_date_filter_string_yearly(mock_dataframe_chain, mock_pyspark_functions):
    """Test date filter with string column and yearly granularity."""
    mock_dataframe_chain.dtypes = [("process_date", "string")]

    result_df, start_date, end_date = data_completeness_monitoring_mws.apply_date_filter(
        mock_dataframe_chain, "process_date", "yearly", "MWS", lookback_days=2
    )

    assert start_date is not None
    assert end_date is not None

def test_apply_date_filter_unsupported_granularity(mock_dataframe_chain, mock_pyspark_functions):
    """Test that unsupported granularity raises ValueError."""
    mock_dataframe_chain.dtypes = [("process_date", "string")]

    with pytest.raises(ValueError, match="Unsupported granularity"):
        data_completeness_monitoring_mws.apply_date_filter(
            mock_dataframe_chain, "process_date", "weekly", "MWS", lookback_days=2
        )

def test_apply_date_filter_lookback_days(mock_dataframe_chain, mock_pyspark_functions):
    """Test that lookback_days correctly computes start and end dates."""
    mock_dataframe_chain.dtypes = [("process_date", "date")]

    _, start_date, end_date = data_completeness_monitoring_mws.apply_date_filter(
        mock_dataframe_chain, "process_date", "daily", "MWS", lookback_days=5
    )

    today = date.today()
    expected_end = today - timedelta(days=1)
    expected_start = expected_end - timedelta(days=4)

    assert end_date == expected_end
    assert start_date == expected_start

# Tests: compute_kafka_offset_stats
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.apply_date_filter')
def test_compute_kafka_offset_stats_success(
        mock_apply_filter, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
):
    """Test successful computation of Kafka offset stats for MWS."""
    inject_spark(monkeypatch, mock_spark)

    today = date.today()
    start_date = today - timedelta(days=2)
    end_date = today - timedelta(days=1)

    mock_apply_filter.return_value = (mock_dataframe_chain, start_date, end_date)
    mock_spark.table.return_value = mock_dataframe_chain

    stats_df, plant_partitions_df, ret_start, ret_end = data_completeness_monitoring_mws.compute_kafka_offset_stats(
        pipeline="MWS",
        input_table="catalog.schema.mws_table_1",
        granularity="daily",
        pipeline_process_date="pipeline_process_date",
        partition_column="pipeline_process_date",
        kafka_offset="kafka_offset",
        kafka_partition="kafka_partition"
    )

    assert ret_start == start_date
    assert ret_end == end_date
    mock_spark.table.assert_called_once_with("catalog.schema.mws_table_1")
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.apply_date_filter')
def test_compute_kafka_offset_stats_table_not_exists(
        mock_apply_filter, mock_spark, mock_pyspark_functions, monkeypatch
):
    """Test that non-existent table raises ValueError."""
    inject_spark(monkeypatch, mock_spark)
    mock_spark.catalog.tableExists.return_value = False

    with pytest.raises(ValueError, match="does not exist"):
        data_completeness_monitoring_mws.compute_kafka_offset_stats(
            pipeline="MWS",
            input_table="catalog.schema.missing_table",
            granularity="daily",
            pipeline_process_date="pipeline_process_date",
            partition_column="pipeline_process_date",
            kafka_offset="kafka_offset",
            kafka_partition="kafka_partition"
        )
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.apply_date_filter')
def test_compute_kafka_offset_stats_sets_spark_conf(
        mock_apply_filter, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
):
    """Test that spark adaptive and partition pruning configs are set."""
    inject_spark(monkeypatch, mock_spark)

    today = date.today()
    start_date = today - timedelta(days=2)
    end_date = today - timedelta(days=1)

    mock_apply_filter.return_value = (mock_dataframe_chain, start_date, end_date)
    mock_spark.table.return_value = mock_dataframe_chain

    data_completeness_monitoring_mws.compute_kafka_offset_stats(
        pipeline="MWS",
        input_table="catalog.schema.mws_table_1",
        granularity="daily",
        pipeline_process_date="pipeline_process_date",
        partition_column="pipeline_process_date",
        kafka_offset="kafka_offset",
        kafka_partition="kafka_partition"
    )

    mock_spark.conf.set.assert_any_call("spark.sql.adaptive.enabled", "true")
    mock_spark.conf.set.assert_any_call("spark.sql.optimizer.dynamicPartitionPruning", "true")
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.apply_date_filter')
def test_compute_kafka_offset_stats_returns_four_values(
        mock_apply_filter, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
):
    """Test that function returns tuple of (stats_df, plant_partitions_df, start_date, end_date)."""
    inject_spark(monkeypatch, mock_spark)

    today = date.today()
    start_date = today - timedelta(days=2)
    end_date = today - timedelta(days=1)

    mock_apply_filter.return_value = (mock_dataframe_chain, start_date, end_date)
    mock_spark.table.return_value = mock_dataframe_chain

    result = data_completeness_monitoring_mws.compute_kafka_offset_stats(
        pipeline="MWS",
        input_table="catalog.schema.mws_table_1",
        granularity="daily",
        pipeline_process_date="pipeline_process_date",
        partition_column="pipeline_process_date",
        kafka_offset="kafka_offset",
        kafka_partition="kafka_partition"
    )

    assert len(result) == 4

# Tests: compute_offset_completeness
def test_compute_offset_completeness_returns_dataframe(mock_dataframe_chain, mock_pyspark_functions):
    """Test that compute_offset_completeness returns a DataFrame."""
    result = data_completeness_monitoring_mws.compute_offset_completeness(mock_dataframe_chain)

    assert result is not None
    mock_dataframe_chain.withColumn.assert_called()
def test_compute_offset_completeness_calls_expected_operations(mock_dataframe_chain, mock_pyspark_functions):
    """Test that compute_offset_completeness performs expected transformations."""
    data_completeness_monitoring_mws.compute_offset_completeness(mock_dataframe_chain)

    # Should call withColumn for expected_count, missing_offsets, missing_count, completeness_percentage
    assert mock_dataframe_chain.withColumn.call_count >= 3
    mock_dataframe_chain.select.assert_called()
def test_compute_offset_completeness_selects_correct_columns(mock_dataframe_chain, mock_pyspark_functions):
    """Test that final select includes required MWS columns."""
    data_completeness_monitoring_mws.compute_offset_completeness(mock_dataframe_chain)

    # select is called with pipeline_process_date, kafka_partition, actual_count, etc.
    mock_dataframe_chain.select.assert_called()

# Tests: compute_full_missing_record
def test_compute_full_missing_record_returns_dataframe(
        mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
):
    """Test that compute_full_missing_record returns a DataFrame."""
    inject_spark(monkeypatch, mock_spark)

    today = date.today()
    start_date = today - timedelta(days=2)
    end_date = today - timedelta(days=1)

    mock_spark.range.return_value = mock_dataframe_chain
    mock_spark.createDataFrame.return_value = mock_dataframe_chain
    mock_dataframe_chain.limit.return_value.count.return_value = 1

    result = data_completeness_monitoring_mws.compute_full_missing_record(
        mock_dataframe_chain, mock_dataframe_chain, start_date, end_date
    )

    assert result is not None
def test_compute_full_missing_record_empty_result(
        mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
):
    """Test compute_full_missing_record returns empty DataFrame when no missing records."""
    inject_spark(monkeypatch, mock_spark)

    today = date.today()
    start_date = today - timedelta(days=2)
    end_date = today - timedelta(days=1)

    mock_spark.range.return_value = mock_dataframe_chain
    mock_dataframe_chain.limit.return_value.count.return_value = 0
    mock_spark.createDataFrame.return_value = mock_dataframe_chain

    result = data_completeness_monitoring_mws.compute_full_missing_record(
        mock_dataframe_chain, mock_dataframe_chain, start_date, end_date
    )

    mock_spark.createDataFrame.assert_called()
def test_compute_full_missing_record_uses_crossjoin(
        mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
):
    """Test that compute_full_missing_record creates calendar via crossJoin."""
    inject_spark(monkeypatch, mock_spark)

    today = date.today()
    start_date = today - timedelta(days=2)
    end_date = today - timedelta(days=1)

    mock_spark.range.return_value = mock_dataframe_chain
    mock_spark.createDataFrame.return_value = mock_dataframe_chain
    mock_dataframe_chain.limit.return_value.count.return_value = 1

    data_completeness_monitoring_mws.compute_full_missing_record(
        mock_dataframe_chain, mock_dataframe_chain, start_date, end_date
    )

    mock_dataframe_chain.crossJoin.assert_called()

# Tests: calculate_completeness_metrics_for_tables
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.compute_full_missing_record')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.compute_offset_completeness')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.compute_kafka_offset_stats')
def test_calculate_completeness_metrics_success(
        mock_stats, mock_completeness, mock_full_missing,
        mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
):
    """Test successful calculation of completeness metrics for MWS table."""
    inject_spark(monkeypatch, mock_spark)

    today = date.today()
    start_date = today - timedelta(days=2)
    end_date = today - timedelta(days=1)

    mock_stats.return_value = (mock_dataframe_chain, mock_dataframe_chain, start_date, end_date)
    mock_completeness.return_value = mock_dataframe_chain
    mock_full_missing.return_value = mock_dataframe_chain

    agg_df, detail_df = data_completeness_monitoring_mws.calculate_completeness_metrics_for_tables(
        pipeline_name="MWS",
        input_table="catalog.schema.mws_table_1",
        granularity="daily",
        pipeline_process_date="pipeline_process_date",
        partition_column="pipeline_process_date",
        kafka_partition="kafka_partition",
        kafka_offset="kafka_offset"
    )

    assert agg_df is not None
    assert detail_df is not None
    mock_stats.assert_called_once()
    mock_completeness.assert_called_once()
    mock_full_missing.assert_called_once()
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.compute_full_missing_record')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.compute_offset_completeness')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.compute_kafka_offset_stats')
def test_calculate_completeness_metrics_unions_completeness_and_full_missing(
        mock_stats, mock_completeness, mock_full_missing,
        mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
):
    """Test that completeness and full_missing DataFrames are unioned."""
    inject_spark(monkeypatch, mock_spark)

    today = date.today()
    start_date = today - timedelta(days=2)
    end_date = today - timedelta(days=1)

    mock_stats.return_value = (mock_dataframe_chain, mock_dataframe_chain, start_date, end_date)
    mock_completeness.return_value = mock_dataframe_chain
    mock_full_missing.return_value = mock_dataframe_chain

    data_completeness_monitoring_mws.calculate_completeness_metrics_for_tables(
        pipeline_name="MWS",
        input_table="catalog.schema.mws_table_1",
        granularity="daily",
        pipeline_process_date="pipeline_process_date",
        partition_column="pipeline_process_date",
        kafka_partition="kafka_partition",
        kafka_offset="kafka_offset"
    )

    mock_dataframe_chain.unionByName.assert_called()
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.compute_full_missing_record')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.compute_offset_completeness')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.compute_kafka_offset_stats')
def test_calculate_completeness_metrics_no_plant_params(
        mock_stats, mock_completeness, mock_full_missing,
        mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
):
    """Test that MWS version does not require plant_id or plant_mapping params."""
    inject_spark(monkeypatch, mock_spark)

    today = date.today()
    start_date = today - timedelta(days=2)
    end_date = today - timedelta(days=1)

    mock_stats.return_value = (mock_dataframe_chain, mock_dataframe_chain, start_date, end_date)
    mock_completeness.return_value = mock_dataframe_chain
    mock_full_missing.return_value = mock_dataframe_chain

    # MWS signature has no plant_id_column, included_plants, plant_mapping_df
    agg_df, detail_df = data_completeness_monitoring_mws.calculate_completeness_metrics_for_tables(
        pipeline_name="MWS",
        input_table="catalog.schema.mws_table_1",
        granularity="daily",
        pipeline_process_date="pipeline_process_date",
        partition_column="pipeline_process_date",
        kafka_partition="kafka_partition",
        kafka_offset="kafka_offset"
    )

    assert agg_df is not None
    assert detail_df is not None

# Tests: process_all_pipeline_monitoring_data
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.calculate_completeness_metrics_for_tables')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.filter_pipelines')
def test_process_all_pipeline_monitoring_data_success(
        mock_filter, mock_calc, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch, sample_config
):
    """Test successful processing of all MWS pipeline monitoring data."""
    inject_spark(monkeypatch, mock_spark)

    mock_filter.return_value = sample_config["pipelines"]
    mock_spark.createDataFrame.return_value = mock_dataframe_chain
    mock_calc.return_value = (mock_dataframe_chain, mock_dataframe_chain)

    final_agg_df, final_detail_df = data_completeness_monitoring_mws.process_all_pipeline_monitoring_data(
        sample_config
    )

    assert final_agg_df is not None
    assert final_detail_df is not None
    assert mock_calc.call_count == 1  # One MWS pipeline with one table
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.calculate_completeness_metrics_for_tables')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.filter_pipelines')
def test_process_all_pipeline_monitoring_data_empty_pipelines(
        mock_filter, mock_calc, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch, sample_config
):
    """Test processing with no pipelines returns empty DataFrames."""
    inject_spark(monkeypatch, mock_spark)

    mock_filter.return_value = {}
    mock_spark.createDataFrame.return_value = mock_dataframe_chain

    final_agg_df, final_detail_df = data_completeness_monitoring_mws.process_all_pipeline_monitoring_data(
        sample_config
    )

    mock_calc.assert_not_called()
    mock_spark.createDataFrame.assert_called()
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.calculate_completeness_metrics_for_tables')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.filter_pipelines')
def test_process_all_pipeline_monitoring_data_handles_value_error(
        mock_filter, mock_calc, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch, sample_config
):
    """Test that ValueError in a table job is handled gracefully."""
    inject_spark(monkeypatch, mock_spark)

    mock_filter.return_value = sample_config["pipelines"]
    mock_spark.createDataFrame.return_value = mock_dataframe_chain
    mock_calc.side_effect = ValueError("Table does not exist")

    final_agg_df, final_detail_df = data_completeness_monitoring_mws.process_all_pipeline_monitoring_data(
        sample_config
    )

    assert final_agg_df is not None
    assert final_detail_df is not None
def completed_future(value):
    future = Future()
    future.set_result(value)
    return future
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.calculate_completeness_metrics_for_tables')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.filter_pipelines')
def test_process_all_pipeline_monitoring_data_uses_threadpool(
        mock_filter, mock_calc, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch, sample_config
):
    """Test that processing uses ThreadPoolExecutor for parallel execution."""
    inject_spark(monkeypatch, mock_spark)

    mock_filter.return_value = sample_config["pipelines"]
    mock_spark.createDataFrame.return_value = mock_dataframe_chain
    mock_calc.return_value = (mock_dataframe_chain, mock_dataframe_chain)

    with patch(
            'map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.ThreadPoolExecutor'
    ) as mock_executor:

        mock_executor_instance = MagicMock()
        mock_executor.return_value.__enter__.return_value = mock_executor_instance
        mock_executor.return_value.__exit__.return_value = False

        # Return a real completed Future each time submit() is called
        mock_executor_instance.submit.side_effect = lambda *args, **kwargs: completed_future(
            (mock_dataframe_chain, mock_dataframe_chain)
        )

        data_completeness_monitoring_mws.process_all_pipeline_monitoring_data(sample_config)

        mock_executor.assert_called()
        assert mock_executor_instance.submit.called

# Tests: merge_into_tables
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.DeltaTable')
def test_merge_into_tables_aggregated(
        mock_delta_table_cls, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
):
    """Test merge operation for MWS aggregated output table."""
    inject_spark(monkeypatch, mock_spark)

    mock_delta = MagicMock()
    mock_delta_table_cls.forName.return_value = mock_delta

    mock_schema_field = MagicMock()
    mock_schema_field.name = "pipeline"
    mock_schema_field.dataType = StringType()
    mock_delta.toDF.return_value.schema = [mock_schema_field]

    mock_dataframe_chain.columns = ["pipeline"]

    mock_merge_builder = MagicMock()
    mock_delta.alias.return_value.merge.return_value = mock_merge_builder
    mock_merge_builder.whenMatchedUpdateAll.return_value = mock_merge_builder
    mock_merge_builder.whenNotMatchedInsertAll.return_value = mock_merge_builder

    aggregated_output_table = "cat.schema.mws_agg_table"

    data_completeness_monitoring_mws.merge_into_tables(
        mock_dataframe_chain, aggregated_output_table, aggregated_output_table
    )

    mock_delta_table_cls.forName.assert_called_once_with(mock_spark, aggregated_output_table)
    mock_merge_builder.execute.assert_called_once()
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.DeltaTable')
def test_merge_into_tables_details_includes_missing_kafka_offsets_key(
        mock_delta_table_cls, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
):
    """Test merge for details table uses missing_kafka_offsets in merge key."""
    inject_spark(monkeypatch, mock_spark)

    mock_delta = MagicMock()
    mock_delta_table_cls.forName.return_value = mock_delta

    mock_schema_field = MagicMock()
    mock_schema_field.name = "pipeline"
    mock_schema_field.dataType = StringType()
    mock_delta.toDF.return_value.schema = [mock_schema_field]

    mock_dataframe_chain.columns = ["pipeline"]

    mock_merge_builder = MagicMock()
    mock_delta.alias.return_value.merge.return_value = mock_merge_builder
    mock_merge_builder.whenMatchedUpdateAll.return_value = mock_merge_builder
    mock_merge_builder.whenNotMatchedInsertAll.return_value = mock_merge_builder

    details_table = "cat.schema.mws_details_table"
    aggregated_table = "cat.schema.mws_agg_table"

    data_completeness_monitoring_mws.merge_into_tables(
        mock_dataframe_chain, details_table, aggregated_table
    )

    merge_call_args = mock_delta.alias.return_value.merge.call_args
    merge_condition = merge_call_args[1].get("condition") or merge_call_args[0][1]
    assert "missing_kafka_offsets" in merge_condition
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.DeltaTable')
def test_merge_into_tables_aggregated_key_cols(
        mock_delta_table_cls, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
):
    """Test that aggregated table merge uses pipeline, pipeline_process_date, table_name, kafka_partition as keys."""
    inject_spark(monkeypatch, mock_spark)

    mock_delta = MagicMock()
    mock_delta_table_cls.forName.return_value = mock_delta
    mock_delta.toDF.return_value.schema = []

    mock_dataframe_chain.columns = []

    mock_merge_builder = MagicMock()
    mock_delta.alias.return_value.merge.return_value = mock_merge_builder
    mock_merge_builder.whenMatchedUpdateAll.return_value = mock_merge_builder
    mock_merge_builder.whenNotMatchedInsertAll.return_value = mock_merge_builder

    agg_table = "cat.schema.mws_agg"

    data_completeness_monitoring_mws.merge_into_tables(
        mock_dataframe_chain, agg_table, agg_table
    )

    merge_call_args = mock_delta.alias.return_value.merge.call_args
    merge_condition = merge_call_args[1].get("condition") or merge_call_args[0][1]
    assert "pipeline" in merge_condition
    assert "pipeline_process_date" in merge_condition
    assert "table_name" in merge_condition
    assert "kafka_partition" in merge_condition

# Tests: write_to_output_tables
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.merge_into_tables')
def test_write_to_output_tables_initial_load(
        mock_merge, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
):
    """Test initial load when tables don't exist."""
    inject_spark(monkeypatch, mock_spark)

    from pyspark.sql.utils import AnalysisException
    try:
        table_not_found_error = AnalysisException("Table not found", "")
    except TypeError:
        table_not_found_error = AnalysisException("Table not found")

    mock_spark.table.side_effect = table_not_found_error
    mock_dataframe_chain.limit.return_value.count.return_value = 5

    data_completeness_monitoring_mws.write_to_output_tables(
        "cat.schema.mws_agg_table",
        "cat.schema.mws_details_table",
        mock_dataframe_chain,
        mock_dataframe_chain
    )

    mock_merge.assert_not_called()
    assert mock_dataframe_chain.write.format.called
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.merge_into_tables')
def test_write_to_output_tables_merge_existing(
        mock_merge, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
):
    """Test merge when tables already exist."""
    inject_spark(monkeypatch, mock_spark)

    mock_spark.table.return_value = mock_dataframe_chain
    mock_dataframe_chain.limit.return_value.count.return_value = 5

    data_completeness_monitoring_mws.write_to_output_tables(
        "cat.schema.mws_agg_table",
        "cat.schema.mws_details_table",
        mock_dataframe_chain,
        mock_dataframe_chain
    )

    assert mock_merge.call_count == 2
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.merge_into_tables')
def test_write_to_output_tables_skips_empty_dataframe(
        mock_merge, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
):
    """Test that empty DataFrames are skipped."""
    inject_spark(monkeypatch, mock_spark)

    mock_dataframe_chain.limit.return_value.count.return_value = 0

    data_completeness_monitoring_mws.write_to_output_tables(
        "cat.schema.mws_agg_table",
        "cat.schema.mws_details_table",
        mock_dataframe_chain,
        mock_dataframe_chain
    )

    mock_merge.assert_not_called()
    mock_dataframe_chain.write.format.assert_not_called()
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.merge_into_tables')
def test_write_to_output_tables_adds_insert_timestamp(
        mock_merge, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
):
    """Test that insert_timestamp column is added before writing."""
    inject_spark(monkeypatch, mock_spark)

    mock_spark.table.return_value = mock_dataframe_chain
    mock_dataframe_chain.limit.return_value.count.return_value = 5

    data_completeness_monitoring_mws.write_to_output_tables(
        "cat.schema.mws_agg_table",
        "cat.schema.mws_details_table",
        mock_dataframe_chain,
        mock_dataframe_chain
    )

    mock_dataframe_chain.withColumn.assert_called()
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.write_to_output_tables')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.process_all_pipeline_monitoring_data')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.create_monitoring_tables')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.get_output_table_name')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.load_config')
def test_main_success(
        mock_load_config, mock_get_table, mock_create, mock_process, mock_write,
        mock_spark, monkeypatch, sample_config
):
    """Test successful execution of MWS main function."""
    inject_spark(monkeypatch, mock_spark)

    mock_load_config.return_value = sample_config
    mock_get_table.side_effect = [
        "cat.schema.mws_agg_table",
        "cat.schema.mws_details_table"
    ]
    mock_process.return_value = (MagicMock(), MagicMock())

    data_completeness_monitoring_mws.main()

    mock_load_config.assert_called_once_with("plant_config.yml")
    assert mock_get_table.call_count == 2
    mock_get_table.assert_any_call(sample_config, config_key="MWS_AGGREGATED_OUTPUT_TABLE")
    mock_get_table.assert_any_call(sample_config, config_key="MWS_DETAILS_OUTPUT_TABLE")
    mock_create.assert_called_once()
    mock_process.assert_called_once_with(sample_config)
    mock_write.assert_called_once()
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.write_to_output_tables')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.process_all_pipeline_monitoring_data')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.create_monitoring_tables')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.get_output_table_name')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.load_config')
def test_main_calls_write_with_correct_arguments(
        mock_load_config, mock_get_table, mock_create, mock_process, mock_write,
        mock_spark, monkeypatch, sample_config
):
    """Test that main passes correct arguments to write_to_output_tables."""
    inject_spark(monkeypatch, mock_spark)

    mock_load_config.return_value = sample_config
    mock_get_table.side_effect = [
        "cat.schema.mws_agg_table",
        "cat.schema.mws_details_table"
    ]

    mock_agg_df = MagicMock(name="agg_df")
    mock_detail_df = MagicMock(name="detail_df")
    mock_process.return_value = (mock_agg_df, mock_detail_df)

    data_completeness_monitoring_mws.main()

    mock_write.assert_called_once_with(
        "cat.schema.mws_agg_table",
        "cat.schema.mws_details_table",
        mock_agg_df,
        mock_detail_df
    )
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.write_to_output_tables')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.process_all_pipeline_monitoring_data')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.create_monitoring_tables')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.get_output_table_name')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_monitoring_mws.load_config')
def test_main_uses_mws_config_keys(
        mock_load_config, mock_get_table, mock_create, mock_process, mock_write,
        mock_spark, monkeypatch, sample_config
):
    """Test that main uses MWS-specific config keys (MWS_AGGREGATED_OUTPUT_TABLE, MWS_DETAILS_OUTPUT_TABLE)."""
    inject_spark(monkeypatch, mock_spark)

    mock_load_config.return_value = sample_config
    mock_get_table.side_effect = [
        "cat.schema.mws_agg_table",
        "cat.schema.mws_details_table"
    ]
    mock_process.return_value = (MagicMock(), MagicMock())

    data_completeness_monitoring_mws.main()

    # MWS uses different config keys than the base module
    mock_get_table.assert_any_call(sample_config, config_key="MWS_AGGREGATED_OUTPUT_TABLE")
    mock_get_table.assert_any_call(sample_config, config_key="MWS_DETAILS_OUTPUT_TABLE")
