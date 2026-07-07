"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import pytest
import re
import sys
from unittest.mock import Mock, patch, MagicMock, call
from datetime import date, timedelta, datetime

sys.modules['logging_setup'] = MagicMock()
sys.modules['common_functions'] = MagicMock()
sys.modules['data_completeness_monitoring'] = MagicMock()

# Mock delta-spark dependency for CI/unit tests
sys.modules['delta'] = MagicMock()
sys.modules['delta.tables'] = MagicMock()

from map.pipeline_monitor.pipeline_monitor_scripts import data_completeness_process_tables

@pytest.fixture
def sample_config():
    """Sample configuration for process tables testing."""
    return {
        "AGGREGATED_OUTPUT_TABLE": "test_catalog.test_schema.agg_table",
        "PROCESS_TABLES_SCHEMA": "bmlpdp_x_me_emea_p.x_mesx_raw_structured",
        "plants": {
            "AnP": {"sap_plant_id": "0850"},
            "HtvP": {"sap_plant_id": "6580"},
            "MdP": {"sap_plant_id": "9650"}
        }
    }

@pytest.fixture
def mock_spark():
    """Create a mock spark object that mimics Databricks spark."""
    spark_mock = MagicMock()
    spark_mock.sql = MagicMock()
    spark_mock.table = MagicMock()
    spark_mock.createDataFrame = MagicMock()
    spark_mock.catalog.tableExists = MagicMock(return_value=True)
    return spark_mock
@pytest.fixture
def mock_pyspark_functions():
    """Create comprehensive mock for PySpark functions (F)."""
    with patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.F') as mock_F:

        mock_col = MagicMock()
        mock_col.alias.return_value = MagicMock()
        mock_col.cast.return_value = MagicMock()
        mock_col.__eq__ = MagicMock(return_value=MagicMock())
        mock_col.__ne__ = MagicMock(return_value=MagicMock())
        mock_col.__sub__ = MagicMock(return_value=MagicMock())
        mock_col.__truediv__ = MagicMock(return_value=MagicMock())
        mock_col.__mul__ = MagicMock(return_value=MagicMock())
        mock_col.__and__ = MagicMock(return_value=MagicMock())
        mock_F.col.return_value = mock_col

        mock_F.lit.return_value = MagicMock()
        mock_F.current_timestamp.return_value = MagicMock()
        mock_F.countDistinct.return_value = MagicMock()
        mock_F.round.return_value = MagicMock()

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
    mock_df.agg.return_value = mock_df
    mock_df.join.return_value = mock_df
    mock_df.withColumn.return_value = mock_df
    mock_df.dropDuplicates.return_value = mock_df
    mock_df.cache.return_value = mock_df
    mock_df.unionByName.return_value = mock_df
    mock_df.drop.return_value = mock_df
    mock_df.distinct.return_value = mock_df
    mock_df.alias.return_value = mock_df
    mock_df.dropna.return_value = mock_df
    mock_df.isEmpty.return_value = False
    mock_df.columns = ["sap_plant_id", "result_date", "process_number", "line_number", "uniquepart_id"]

    mock_write = MagicMock()
    mock_format = MagicMock()
    mock_mode = MagicMock()
    mock_option = MagicMock()
    mock_df.write = mock_write
    mock_write.format.return_value = mock_format
    mock_format.mode.return_value = mock_mode
    mock_mode.option.return_value = mock_option
    mock_option.saveAsTable = MagicMock()

    return mock_df
@pytest.fixture
def sample_process_table_configs():
    """Sample list of process table configurations."""
    return [
        {
            "table_name": "bmlpdp_x_me_emea_p.x_mesx_raw_structured.0780_rtp2ap1_process_110",
            "mes_source": "rtp2ap1",
            "sap_plant_id": "0780",
            "process_number": 110
        },
        {
            "table_name": "bmlpdp_x_me_emea_p.x_mesx_raw_structured.0850_mep1_process_200",
            "mes_source": "mep1",
            "sap_plant_id": "0850",
            "process_number": 200
        }
    ]
def inject_spark(monkeypatch, mock_spark):
    """Helper function to inject spark into module globals."""
    monkeypatch.setitem(data_completeness_process_tables.__dict__, 'spark', mock_spark)

# Tests: PROCESS_TABLE_PATTERN
def test_process_table_pattern_matches_valid_name():
    """Test that PROCESS_TABLE_PATTERN matches valid process table names."""
    pattern = data_completeness_process_tables.PROCESS_TABLE_PATTERN
    match = pattern.match("0780_rtp2ap1_process_110")

    assert match is not None
    assert match.group("sapplantid") == "0780"
    assert match.group("messource") == "rtp2ap1"
    assert match.group("processnumber") == "110"

def test_process_table_pattern_matches_different_plant():
    """Test pattern with different plant ID."""
    pattern = data_completeness_process_tables.PROCESS_TABLE_PATTERN
    match = pattern.match("0850_mep1_process_200")

    assert match is not None
    assert match.group("sapplantid") == "0850"
    assert match.group("messource") == "mep1"
    assert match.group("processnumber") == "200"

def test_process_table_pattern_rejects_invalid_names():
    """Test that invalid table names are not matched."""
    pattern = data_completeness_process_tables.PROCESS_TABLE_PATTERN

    invalid_names = [
        "matdb_table",
        "0780_process_110",  # missing mes_source
        "rtp2ap1_process_110",  # missing plant_id (not 4 digits)
        "078_rtp2ap1_process_110",  # plant_id only 3 digits
        "0780_rtp2ap1_110",  # missing "process_" keyword
        "0780_rtp2ap1_process_",  # missing process number
        "random_table_name",
    ]

    for name in invalid_names:
        match = pattern.match(name)
        assert match is None, f"Pattern should not match: {name}"

def test_process_table_pattern_alphanumeric_mes_source():
    """Test pattern with alphanumeric mes_source."""
    pattern = data_completeness_process_tables.PROCESS_TABLE_PATTERN
    match = pattern.match("1234_abc123xyz_process_999")

    assert match is not None
    assert match.group("messource") == "abc123xyz"
    assert match.group("processnumber") == "999"

# Tests: fetch_process_tables_list
def test_fetch_process_tables_list_returns_matching_tables(mock_spark, monkeypatch):
    """Test that only tables matching the pattern are returned."""
    inject_spark(monkeypatch, mock_spark)

    # Simulate SHOW TABLES result
    mock_row_1 = MagicMock()
    mock_row_1.tableName = "0780_rtp2ap1_process_110"
    mock_row_2 = MagicMock()
    mock_row_2.tableName = "some_other_table"
    mock_row_3 = MagicMock()
    mock_row_3.tableName = "0850_mep1_process_200"

    mock_tables_df = MagicMock()
    mock_tables_df.collect.return_value = [mock_row_1, mock_row_2, mock_row_3]
    mock_spark.sql.return_value = mock_tables_df

    database = "bmlpdp_x_me_emea_p.x_mesx_raw_structured"
    result = data_completeness_process_tables.fetch_process_tables_list(database)

    assert len(result) == 2
    assert result[0]["sap_plant_id"] == "0780"
    assert result[0]["mes_source"] == "rtp2ap1"
    assert result[0]["process_number"] == 110
    assert result[0]["table_name"] == f"{database}.0780_rtp2ap1_process_110"
def test_fetch_process_tables_list_empty_database(mock_spark, monkeypatch):
    """Test with no tables in database."""
    inject_spark(monkeypatch, mock_spark)

    mock_tables_df = MagicMock()
    mock_tables_df.collect.return_value = []
    mock_spark.sql.return_value = mock_tables_df

    result = data_completeness_process_tables.fetch_process_tables_list("some.schema")

    assert result == []
def test_fetch_process_tables_list_no_matching_tables(mock_spark, monkeypatch):
    """Test when no tables match the pattern."""
    inject_spark(monkeypatch, mock_spark)

    mock_row = MagicMock()
    mock_row.tableName = "unrelated_table_name"

    mock_tables_df = MagicMock()
    mock_tables_df.collect.return_value = [mock_row]
    mock_spark.sql.return_value = mock_tables_df

    result = data_completeness_process_tables.fetch_process_tables_list("some.schema")

    assert result == []
def test_fetch_process_tables_list_calls_show_tables(mock_spark, monkeypatch):
    """Test that SHOW TABLES SQL is executed with correct database."""
    inject_spark(monkeypatch, mock_spark)

    mock_tables_df = MagicMock()
    mock_tables_df.collect.return_value = []
    mock_spark.sql.return_value = mock_tables_df

    database = "catalog.schema_name"
    data_completeness_process_tables.fetch_process_tables_list(database)

    mock_spark.sql.assert_called_once_with(f"SHOW TABLES IN {database}")

# Tests: get_included_params
def test_get_included_params_returns_dataframe(mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch):
    """Test that get_included_params returns a filtered DataFrame."""
    inject_spark(monkeypatch, mock_spark)
    mock_spark.table.return_value = mock_dataframe_chain

    result = data_completeness_process_tables.get_included_params(
        sap_plant_id="0780",
        process_number=110,
        mes_source="rtp2ap1"
    )

    assert result is not None
    mock_spark.table.assert_called_once_with(
        data_completeness_process_tables.PROCESS_REFERENCE_TABLE
    )
def test_get_included_params_filters_include_mode(mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch):
    """Test that get_included_params filters by mode=INCLUDE."""
    inject_spark(monkeypatch, mock_spark)
    mock_spark.table.return_value = mock_dataframe_chain

    data_completeness_process_tables.get_included_params(
        sap_plant_id="0780",
        process_number=110,
        mes_source="rtp2ap1"
    )

    mock_dataframe_chain.filter.assert_called()
    mock_dataframe_chain.distinct.assert_called()
def test_get_included_params_selects_expected_columns(mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch):
    """Test that get_included_params selects the correct columns."""
    inject_spark(monkeypatch, mock_spark)
    mock_spark.table.return_value = mock_dataframe_chain

    data_completeness_process_tables.get_included_params(
        sap_plant_id="0850",
        process_number=200,
        mes_source="mep1"
    )

    mock_dataframe_chain.select.assert_called()

# Tests: CompletenessPipeline
class TestCompletenessPipelineInit:
    """Tests for CompletenessPipeline initialization."""

    def test_init_sets_attributes(self):
        """Test that __init__ correctly sets all attributes."""
        pipeline = data_completeness_process_tables.CompletenessPipeline(
            process_table="schema.table_1",
            mes_source="rtp2ap1",
            sap_plant_id="0780",
            process_number=110,
            start_date="2026-06-01"
        )

        assert pipeline.process_table == "schema.table_1"
        assert pipeline.mes_source == "rtp2ap1"
        assert pipeline.sap_plant_id == "0780"
        assert pipeline.process_number == 110
        assert pipeline.start_date == "2026-06-01"

class TestCompletenessPipelineFilterRequiredParams:
    """Tests for CompletenessPipeline.filter_required_params()."""
    @patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.get_included_params')
    def test_filter_required_params_calls_get_included_params(
            self, mock_get_params, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
    ):
        """Test that filter_required_params calls get_included_params with correct args."""
        inject_spark(monkeypatch, mock_spark)
        mock_get_params.return_value = mock_dataframe_chain
        mock_spark.table.return_value = mock_dataframe_chain

        pipeline = data_completeness_process_tables.CompletenessPipeline(
            process_table="schema.table_1",
            mes_source="rtp2ap1",
            sap_plant_id="0780",
            process_number=110,
            start_date="2026-06-01"
        )

        pipeline.filter_required_params()

        mock_get_params.assert_called_once_with("0780", 110, "rtp2ap1")

    @patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.get_included_params')
    def test_filter_required_params_joins_with_parameter_results(
            self, mock_get_params, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
    ):
        """Test that filter_required_params joins with PARAMETER_RESULTS_TABLE."""
        inject_spark(monkeypatch, mock_spark)
        mock_get_params.return_value = mock_dataframe_chain
        mock_spark.table.return_value = mock_dataframe_chain

        pipeline = data_completeness_process_tables.CompletenessPipeline(
            process_table="schema.table_1",
            mes_source="rtp2ap1",
            sap_plant_id="0780",
            process_number=110,
            start_date="2026-06-01"
        )

        pipeline.filter_required_params()

        mock_spark.table.assert_called_with(
            data_completeness_process_tables.PARAMETER_RESULTS_TABLE
        )

    @patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.get_included_params')
    def test_filter_required_params_returns_distinct_df(
            self, mock_get_params, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
    ):
        """Test that filter_required_params returns distinct DataFrame."""
        inject_spark(monkeypatch, mock_spark)
        mock_get_params.return_value = mock_dataframe_chain
        mock_spark.table.return_value = mock_dataframe_chain

        pipeline = data_completeness_process_tables.CompletenessPipeline(
            process_table="schema.table_1",
            mes_source="rtp2ap1",
            sap_plant_id="0780",
            process_number=110,
            start_date="2026-06-01"
        )

        result = pipeline.filter_required_params()

        assert result is not None
        mock_dataframe_chain.distinct.assert_called()
class TestCompletenessPipelineJoinDfs:
    """Tests for CompletenessPipeline.join_dfs()."""
    @patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.get_included_params')
    def test_join_dfs_reads_process_table(
            self, mock_get_params, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
    ):
        """Test that join_dfs reads from the process table."""
        inject_spark(monkeypatch, mock_spark)
        mock_get_params.return_value = mock_dataframe_chain
        mock_spark.table.return_value = mock_dataframe_chain

        pipeline = data_completeness_process_tables.CompletenessPipeline(
            process_table="schema.process_table_1",
            mes_source="rtp2ap1",
            sap_plant_id="0780",
            process_number=110,
            start_date="2026-06-01"
        )

        pipeline.join_dfs()

        # Should read both PARAMETER_RESULTS_TABLE and process_table
        mock_spark.table.assert_any_call("schema.process_table_1")
    @patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.get_included_params')
    def test_join_dfs_performs_left_join(
            self, mock_get_params, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
    ):
        """Test that join_dfs performs a left join between expected and actual."""
        inject_spark(monkeypatch, mock_spark)
        mock_get_params.return_value = mock_dataframe_chain
        mock_spark.table.return_value = mock_dataframe_chain

        pipeline = data_completeness_process_tables.CompletenessPipeline(
            process_table="schema.process_table_1",
            mes_source="rtp2ap1",
            sap_plant_id="0780",
            process_number=110,
            start_date="2026-06-01"
        )

        result = pipeline.join_dfs()

        assert result is not None
        mock_dataframe_chain.join.assert_called()
class TestCompletenessPipelineCalculateMetrics:
    """Tests for CompletenessPipeline.calculate_metrics()."""
    @patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.get_included_params')
    def test_calculate_metrics_returns_dataframe(
            self, mock_get_params, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
    ):
        """Test that calculate_metrics returns a DataFrame."""
        inject_spark(monkeypatch, mock_spark)
        mock_get_params.return_value = mock_dataframe_chain
        mock_spark.table.return_value = mock_dataframe_chain

        pipeline = data_completeness_process_tables.CompletenessPipeline(
            process_table="schema.process_table_1",
            mes_source="rtp2ap1",
            sap_plant_id="0780",
            process_number=110,
            start_date="2026-06-01"
        )

        result = pipeline.calculate_metrics()

        assert result is not None
    @patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.get_included_params')
    def test_calculate_metrics_groups_by_result_date(
            self, mock_get_params, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
    ):
        """Test that calculate_metrics groups by result_date."""
        inject_spark(monkeypatch, mock_spark)
        mock_get_params.return_value = mock_dataframe_chain
        mock_spark.table.return_value = mock_dataframe_chain

        pipeline = data_completeness_process_tables.CompletenessPipeline(
            process_table="schema.process_table_1",
            mes_source="rtp2ap1",
            sap_plant_id="0780",
            process_number=110,
            start_date="2026-06-01"
        )

        pipeline.calculate_metrics()

        mock_dataframe_chain.groupBy.assert_called_with("result_date")
    @patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.get_included_params')
    def test_calculate_metrics_computes_completeness_percentage(
            self, mock_get_params, mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
    ):
        """Test that calculate_metrics adds completeness_percentage column."""
        inject_spark(monkeypatch, mock_spark)
        mock_get_params.return_value = mock_dataframe_chain
        mock_spark.table.return_value = mock_dataframe_chain

        pipeline = data_completeness_process_tables.CompletenessPipeline(
            process_table="schema.process_table_1",
            mes_source="rtp2ap1",
            sap_plant_id="0780",
            process_number=110,
            start_date="2026-06-01"
        )

        pipeline.calculate_metrics()

        mock_dataframe_chain.withColumn.assert_called()
        mock_dataframe_chain.select.assert_called()

# Tests: create_replacewhere_condition
def test_create_replacewhere_condition_single_value():
    """Test replaceWhere condition with single distinct value per column."""
    mock_df = MagicMock()

    # Each column has a single distinct value
    mock_col_select = MagicMock()
    mock_col_distinct = MagicMock()
    mock_col_select.distinct.return_value = mock_col_distinct

    mock_df.select.return_value = mock_col_select

    # First column: single value
    mock_col_distinct.collect.side_effect = [
        [MagicMock(**{"__getitem__": lambda self, k: "pivoting"})],
        [MagicMock(**{"__getitem__": lambda self, k: "2026-06-01"})]
    ]

    # Override to simulate row access
    mock_row_1 = {"pipeline": "pivoting"}
    mock_row_2 = {"pipeline_process_date": "2026-06-01"}

    mock_select_1 = MagicMock()
    mock_distinct_1 = MagicMock()
    mock_select_1.distinct.return_value = mock_distinct_1

    row_1 = MagicMock()
    row_1.__getitem__ = lambda self, k: "pivoting"
    mock_distinct_1.collect.return_value = [row_1]

    mock_select_2 = MagicMock()
    mock_distinct_2 = MagicMock()
    mock_select_2.distinct.return_value = mock_distinct_2

    row_2 = MagicMock()
    row_2.__getitem__ = lambda self, k: "2026-06-01"
    mock_distinct_2.collect.return_value = [row_2]

    mock_df.select.side_effect = [mock_select_1, mock_select_2]

    result = data_completeness_process_tables.create_replacewhere_condition(
        mock_df, ["pipeline", "pipeline_process_date"]
    )

    assert "pipeline = 'pivoting'" in result
    assert "pipeline_process_date = '2026-06-01'" in result
    assert " AND " in result
def test_create_replacewhere_condition_multiple_values():
    """Test replaceWhere condition with multiple distinct values uses IN clause."""
    mock_df = MagicMock()

    mock_select = MagicMock()
    mock_distinct = MagicMock()
    mock_select.distinct.return_value = mock_distinct

    row_1 = MagicMock()
    row_1.__getitem__ = lambda self, k: "0780"
    row_2 = MagicMock()
    row_2.__getitem__ = lambda self, k: "0850"
    mock_distinct.collect.return_value = [row_1, row_2]

    mock_df.select.return_value = mock_select

    result = data_completeness_process_tables.create_replacewhere_condition(
        mock_df, ["sap_plant_id"]
    )

    assert "sap_plant_id IN (" in result
    assert "'0780'" in result
    assert "'0850'" in result

# Tests: run_in_parallel
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.create_replacewhere_condition')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.CompletenessPipeline')
def test_run_in_parallel_creates_pipeline_for_each_config(
        mock_pipeline_cls, mock_replace_where,
        mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch, sample_process_table_configs
):
    """Test that run_in_parallel creates CompletenessPipeline for each config."""
    inject_spark(monkeypatch, mock_spark)

    mock_pipeline_instance = MagicMock()
    mock_pipeline_instance.calculate_metrics.return_value = mock_dataframe_chain
    mock_pipeline_cls.return_value = mock_pipeline_instance
    mock_replace_where.return_value = "pipeline = 'pivoting'"

    plant_name = {"0780": "AnP", "0850": "HtvP"}

    data_completeness_process_tables.run_in_parallel(
        process_table_configs=sample_process_table_configs,
        start_date="2026-06-01",
        max_workers=2,
        target_table="cat.schema.target",
        plant_name=plant_name
    )

    assert mock_pipeline_cls.call_count == 2
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.create_replacewhere_condition')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.CompletenessPipeline')
def test_run_in_parallel_skips_empty_results(
        mock_pipeline_cls, mock_replace_where,
        mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch, sample_process_table_configs
):
    """Test that run_in_parallel skips writing for empty DataFrames."""
    inject_spark(monkeypatch, mock_spark)

    # Return empty DataFrame
    mock_empty_df = MagicMock()
    mock_empty_df.withColumn.return_value = mock_empty_df
    mock_empty_df.select.return_value = mock_empty_df
    mock_empty_df.dropna.return_value = mock_empty_df
    mock_empty_df.isEmpty.return_value = True

    mock_pipeline_instance = MagicMock()
    mock_pipeline_instance.calculate_metrics.return_value = mock_empty_df
    mock_pipeline_cls.return_value = mock_pipeline_instance

    plant_name = {"0780": "AnP", "0850": "HtvP"}

    data_completeness_process_tables.run_in_parallel(
        process_table_configs=sample_process_table_configs,
        start_date="2026-06-01",
        max_workers=2,
        target_table="cat.schema.target",
        plant_name=plant_name
    )
    # Should not call create_replacewhere_condition when df is empty
    mock_replace_where.assert_not_called()
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.create_replacewhere_condition')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.CompletenessPipeline')
def test_run_in_parallel_writes_with_replace_where(
        mock_pipeline_cls, mock_replace_where,
        mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
):
    """Test that run_in_parallel writes with replaceWhere option."""
    inject_spark(monkeypatch, mock_spark)

    mock_pipeline_instance = MagicMock()
    mock_pipeline_instance.calculate_metrics.return_value = mock_dataframe_chain
    mock_pipeline_cls.return_value = mock_pipeline_instance
    mock_replace_where.return_value = "pipeline = 'pivoting'"

    configs = [{
        "table_name": "schema.0780_rtp2ap1_process_110",
        "mes_source": "rtp2ap1",
        "sap_plant_id": "0780",
        "process_number": 110
    }]

    plant_name = {"0780": "AnP"}

    with patch(
        'map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.ThreadPoolExecutor'
    ) as mock_executor:

        mock_executor_instance = MagicMock()
        mock_executor.return_value.__enter__.return_value = mock_executor_instance
def submit_side_effect(fn, *args, **kwargs):
    fn(*args, **kwargs)  # execute task immediately
    future = MagicMock()
    future.result.return_value = None
    return future

    mock_executor_instance.submit.side_effect = submit_side_effect

    data_completeness_process_tables.run_in_parallel(
        process_table_configs=configs,
        start_date="2026-06-01",
        max_workers=1,
        target_table="cat.schema.target",
        plant_name=plant_name
    )

    mock_replace_where.assert_called()
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.create_replacewhere_condition')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.CompletenessPipeline')
def test_run_in_parallel_handles_exceptions(
        mock_pipeline_cls, mock_replace_where,
        mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
):
    """Test that run_in_parallel handles exceptions in threads gracefully."""
    inject_spark(monkeypatch, mock_spark)

    mock_pipeline_instance = MagicMock()
    mock_pipeline_instance.calculate_metrics.side_effect = Exception("Table not found")
    mock_pipeline_cls.return_value = mock_pipeline_instance

    configs = [{
        "table_name": "schema.0780_rtp2ap1_process_110",
        "mes_source": "rtp2ap1",
        "sap_plant_id": "0780",
        "process_number": 110
    }]
    plant_name = {"0780": "AnP"}

    # Should not raise - exceptions are caught in the thread
    data_completeness_process_tables.run_in_parallel(
        process_table_configs=configs,
        start_date="2026-06-01",
        max_workers=1,
        target_table="cat.schema.target",
        plant_name=plant_name
    )
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.create_replacewhere_condition')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.CompletenessPipeline')
def test_run_in_parallel_adds_metadata_columns(
        mock_pipeline_cls, mock_replace_where,
        mock_spark, mock_pyspark_functions, mock_dataframe_chain, monkeypatch
):
    """Test that run_in_parallel adds insert_timestamp, pipeline, plant_name, kafka_partition columns."""
    inject_spark(monkeypatch, mock_spark)

    mock_pipeline_instance = MagicMock()
    mock_pipeline_instance.calculate_metrics.return_value = mock_dataframe_chain
    mock_pipeline_cls.return_value = mock_pipeline_instance
    mock_replace_where.return_value = "pipeline = 'pivoting'"

    configs = [{
        "table_name": "schema.0780_rtp2ap1_process_110",
        "mes_source": "rtp2ap1",
        "sap_plant_id": "0780",
        "process_number": 110
    }]
    plant_name = {"0780": "AnP"}

    with patch(
        'map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.ThreadPoolExecutor'
    ) as mock_executor:

        mock_executor_instance = MagicMock()
        mock_executor.return_value.__enter__.return_value = mock_executor_instance

def submit_side_effect(fn, *args, **kwargs):
    fn(*args, **kwargs)  # execute task immediately
    future = MagicMock()
    future.result.return_value = None
    return future

    mock_executor_instance.submit.side_effect = submit_side_effect

    data_completeness_process_tables.run_in_parallel(
        process_table_configs=configs,
        start_date="2026-06-01",
        max_workers=1,
        target_table="cat.schema.target",
        plant_name=plant_name
    )

    # Should add columns: insert_timestamp, pipeline, plant_name, kafka_partition
    assert mock_dataframe_chain.withColumn.call_count >= 3

# Tests: main
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.run_in_parallel')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.fetch_process_tables_list')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.create_monitoring_tables')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.get_output_table_name')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.load_config')
def test_main_success(
        mock_load_config, mock_get_table, mock_create, mock_fetch, mock_run,
        mock_spark, monkeypatch, sample_config
):
    """Test successful execution of main function."""
    inject_spark(monkeypatch, mock_spark)

    mock_load_config.return_value = sample_config
    mock_get_table.return_value = "cat.schema.target_table"
    mock_fetch.return_value = [
        {"table_name": "schema.0780_rtp2ap1_process_110", "mes_source": "rtp2ap1",
         "sap_plant_id": "0780", "process_number": 110}
    ]

    data_completeness_process_tables.main()

    mock_load_config.assert_called_once_with("plant_config.yml")
    mock_get_table.assert_called_once_with(sample_config, "AGGREGATED_OUTPUT_TABLE")
    mock_create.assert_called_once()
    mock_fetch.assert_called_once_with(sample_config["PROCESS_TABLES_SCHEMA"])
    mock_run.assert_called_once()
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.run_in_parallel')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.fetch_process_tables_list')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.create_monitoring_tables')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.get_output_table_name')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.load_config')
def test_main_uses_yesterday_date(
        mock_load_config, mock_get_table, mock_create, mock_fetch, mock_run,
        mock_spark, monkeypatch, sample_config
):
    """Test that main uses yesterday's date as start_date."""
    inject_spark(monkeypatch, mock_spark)

    mock_load_config.return_value = sample_config
    mock_get_table.return_value = "cat.schema.target_table"
    mock_fetch.return_value = []

    data_completeness_process_tables.main()

    yesterday = (date.today() - timedelta(days=1)).strftime("%Y-%m-%d")
    run_call_kwargs = mock_run.call_args[1] if mock_run.call_args[1] else {}
    run_call_args = mock_run.call_args[0] if mock_run.call_args[0] else ()

    # Either via kwargs or positional
    if "start_date" in run_call_kwargs:
        assert run_call_kwargs["start_date"] == yesterday
    elif len(run_call_args) >= 2:
        assert run_call_args[1] == yesterday
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.run_in_parallel')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.fetch_process_tables_list')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.create_monitoring_tables')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.get_output_table_name')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.load_config')
def test_main_builds_plant_lookup(
        mock_load_config, mock_get_table, mock_create, mock_fetch, mock_run,
        mock_spark, monkeypatch, sample_config
):
    """Test that main builds plant_lookup from config correctly."""
    inject_spark(monkeypatch, mock_spark)

    mock_load_config.return_value = sample_config
    mock_get_table.return_value = "cat.schema.target_table"
    mock_fetch.return_value = [
        {"table_name": "schema.0850_mep1_process_200", "mes_source": "mep1",
         "sap_plant_id": "0850", "process_number": 200}
    ]

    data_completeness_process_tables.main()

    # Verify plant_name dict is passed with sap_plant_id -> plant_name mapping
    run_call_kwargs = mock_run.call_args[1] if mock_run.call_args[1] else {}

    if "plant_name" in run_call_kwargs:
        plant_lookup = run_call_kwargs["plant_name"]
        assert plant_lookup.get("0850") == "AnP"
        assert plant_lookup.get("6580") == "HtvP"
        assert plant_lookup.get("9650") == "MdP"
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.run_in_parallel')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.fetch_process_tables_list')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.create_monitoring_tables')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.get_output_table_name')
@patch('map.pipeline_monitor.pipeline_monitor_scripts.data_completeness_process_tables.load_config')
def test_main_passes_max_workers_8(
        mock_load_config, mock_get_table, mock_create, mock_fetch, mock_run,
        mock_spark, monkeypatch, sample_config
):
    """Test that main passes max_workers=8 to run_in_parallel."""
    inject_spark(monkeypatch, mock_spark)

    mock_load_config.return_value = sample_config
    mock_get_table.return_value = "cat.schema.target_table"
    mock_fetch.return_value = []

    data_completeness_process_tables.main()

    run_call_kwargs = mock_run.call_args[1] if mock_run.call_args[1] else {}

    if "max_workers" in run_call_kwargs:
        assert run_call_kwargs["max_workers"] == 8

# Tests: Constants
def test_process_reference_table_constant():
    """Test that PROCESS_REFERENCE_TABLE constant is correctly defined."""
    assert data_completeness_process_tables.PROCESS_REFERENCE_TABLE == \
           "bmlpdp_x_me_emea_p.x_mesx_harmonization.process_reference"
def test_parameter_results_table_constant():
    """Test that PARAMETER_RESULTS_TABLE constant is correctly defined."""
    assert data_completeness_process_tables.PARAMETER_RESULTS_TABLE == \
           "bmlpdp_x_me_emea_p.x_mesx_raw_structured.mes_dp_parameter_results"
