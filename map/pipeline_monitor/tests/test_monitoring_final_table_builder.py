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

sys.modules['logging_setup'] = MagicMock()
sys.modules['common_functions'] = MagicMock()

from map.pipeline_monitor.pipeline_monitor_scripts import monitoring_final_table_builder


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
    monkeypatch.setitem(monitoring_final_table_builder.__dict__, 'spark', mock_spark)


@pytest.fixture
def mock_dataframe():
    """Create a mock DataFrame with necessary methods."""
    mock_df = MagicMock()
    mock_df.join = MagicMock(return_value=mock_df)
    mock_df.withColumn = MagicMock(return_value=mock_df)
    mock_df.select = MagicMock(return_value=mock_df)
    mock_df.filter = MagicMock(return_value=mock_df)
    mock_df.groupBy = MagicMock(return_value=mock_df)
    mock_df.agg = MagicMock(return_value=mock_df)
    mock_df.alias = MagicMock(return_value=mock_df)
    mock_df.distinct = MagicMock(return_value=mock_df)
    mock_df.drop = MagicMock(return_value=mock_df)
    mock_df.count = MagicMock(return_value=10)

    mock_write = MagicMock()
    mock_mode = MagicMock()
    mock_option = MagicMock()

    mock_df.write = mock_write
    mock_write.mode = MagicMock(return_value=mock_mode)
    mock_mode.option = MagicMock(return_value=mock_option)
    mock_option.saveAsTable = MagicMock()

    return mock_df


def test_create_monitoring_table(monkeypatch, mock_spark):
    """Test creating monitoring table if not exists."""
    inject_spark(monkeypatch, mock_spark)

    monitoring_final_table_builder.create_monitoring_table('catalog.schema.monitoring_table')

    mock_spark.sql.assert_called_once()
    call_args = mock_spark.sql.call_args[0][0]
    assert 'CREATE TABLE IF NOT EXISTS' in call_args
    assert 'catalog.schema.monitoring_table' in call_args


def test_get_latest_records(monkeypatch, mock_spark, mock_dataframe):
    """Test getting latest records per partition."""
    inject_spark(monkeypatch, mock_spark)

    mock_F = MagicMock()
    mock_Window = MagicMock()

    mock_window_spec = MagicMock()
    mock_Window.partitionBy.return_value.orderBy.return_value = mock_window_spec

    mock_row_num = MagicMock()
    mock_row_num.over.return_value = MagicMock()
    mock_F.row_number.return_value = mock_row_num
    mock_F.desc.return_value = MagicMock()
    mock_F.col.return_value = MagicMock()

    monkeypatch.setattr(monitoring_final_table_builder, 'F', mock_F)
    monkeypatch.setattr(monitoring_final_table_builder, 'Window', mock_Window)

    result = monitoring_final_table_builder.get_latest_records(
        mock_dataframe,
        ["pipeline", "plant_name"],
        "timestamp"
    )

    assert mock_dataframe.withColumn.called
    assert mock_dataframe.filter.called
    assert mock_dataframe.drop.called
    assert result == mock_dataframe


def test_build_mappings_from_config():
    """Test building mappings from configuration."""
    mock_config = {
        'plants': {
            'plant1': {'kafka_name': 'p1'},
            'plant2': {'kafka_name': 'p2'}
        },
        'pipelines': {
            'pipeline1': {
                'tables': [
                    {
                        'table': 'table1',
                        'topic': 'topic_{plant}',
                        'exclude_plants': [],
                        'plant_specific': {}
                    }
                ]
            }
        }
    }

    with patch.object(monitoring_final_table_builder, 'filter_pipelines') as mock_filter, \
            patch.object(monitoring_final_table_builder, 'normalize_pipeline_config') as mock_normalize:
        mock_filter.return_value = mock_config['pipelines']
        mock_normalize.return_value = [
            {
                'table': 'table1',
                'topic': 'topic_{plant}',
                'exclude_plants': [],
                'plant_specific': {}
            }
        ]

        result = monitoring_final_table_builder.build_mappings_from_config(mock_config)

        assert len(result) == 2  # 2 plants
        assert result[0]['pipeline'] == 'pipeline1'
        assert result[0]['plant_name'] == 'plant1'
        assert result[0]['table_name'] == 'table1'


def test_calculate_kafka_activity(monkeypatch, mock_spark, mock_dataframe):
    """Test calculating Kafka activity metrics."""
    inject_spark(monkeypatch, mock_spark)

    mock_F = MagicMock()

    mock_col_result = MagicMock()
    mock_col_result.__gt__ = MagicMock(return_value=MagicMock())
    mock_col_result.__ge__ = MagicMock(return_value=MagicMock())

    mock_F.col.return_value = mock_col_result
    mock_F.current_timestamp.return_value = MagicMock()
    mock_F.expr.return_value = MagicMock()
    mock_F.lit.return_value = MagicMock()
    mock_F.min.return_value = MagicMock()
    mock_F.max.return_value = MagicMock()
    mock_F.sum.return_value = MagicMock()
    mock_F.avg.return_value = MagicMock()
    mock_F.count.return_value = MagicMock()

    monkeypatch.setattr(monitoring_final_table_builder, 'F', mock_F)

    result = monitoring_final_table_builder.calculate_kafka_activity(
        mock_dataframe,
        mock_dataframe
    )

    assert mock_dataframe.join.called
    assert mock_dataframe.withColumn.called
    assert mock_dataframe.filter.called
    assert mock_dataframe.groupBy.called
    assert mock_dataframe.agg.called
    assert result == mock_dataframe


def test_calculate_health_status(monkeypatch, mock_spark, mock_dataframe):
    """Test health status calculation logic."""
    inject_spark(monkeypatch, mock_spark)

    mock_F = MagicMock()

    mock_col_result = MagicMock()
    mock_col_result.__le__ = MagicMock(return_value=MagicMock())
    mock_col_result.__gt__ = MagicMock(return_value=MagicMock())
    mock_col_result.__eq__ = MagicMock(return_value=MagicMock())
    mock_col_result.__and__ = MagicMock(return_value=MagicMock())
    mock_col_result.__truediv__ = MagicMock(return_value=mock_col_result)
    mock_col_result.__sub__ = MagicMock(return_value=mock_col_result)

    mock_F.col.return_value = mock_col_result
    mock_F.lit.return_value = mock_col_result
    mock_F.unix_timestamp.return_value = mock_col_result
    mock_F.current_timestamp.return_value = mock_col_result

    mock_when_result = MagicMock()
    mock_when_result.when.return_value = mock_when_result
    mock_when_result.otherwise.return_value = MagicMock()
    mock_F.when.return_value = mock_when_result

    monkeypatch.setattr(monitoring_final_table_builder, 'F', mock_F)

    result = monitoring_final_table_builder.calculate_health_status(mock_dataframe)

    assert mock_dataframe.withColumn.called
    assert result == mock_dataframe


def test_process_consolidated_mapping(monkeypatch, mock_spark, mock_dataframe):
    """Test processing consolidated mapping with all joins and calculations."""
    inject_spark(monkeypatch, mock_spark)

    mock_config = {
        'plants': {
            'plant1': {'kafka_name': 'p1'}
        },
        'pipelines': {
            'pipeline1': {
                'tables': [{'table': 'table1', 'topic': 'topic1'}]
            }
        }
    }

    mock_F = MagicMock()
    mock_F.round.return_value = MagicMock()
    mock_F.unix_timestamp.return_value = MagicMock()
    mock_F.coalesce.return_value = MagicMock()
    mock_F.col.return_value = MagicMock()
    mock_F.lit.return_value = MagicMock()
    mock_F.current_timestamp.return_value = MagicMock()
    mock_F.to_date.return_value = MagicMock()

    monkeypatch.setattr(monitoring_final_table_builder, 'F', mock_F)

    with patch.object(monitoring_final_table_builder, 'get_output_table_name') as mock_get_output, \
            patch.object(monitoring_final_table_builder, 'get_latest_records') as mock_latest, \
            patch.object(monitoring_final_table_builder, 'build_mappings_from_config') as mock_build, \
            patch.object(monitoring_final_table_builder, 'calculate_kafka_activity') as mock_kafka, \
            patch.object(monitoring_final_table_builder, 'calculate_health_status') as mock_health:
        mock_get_output.side_effect = ['pipeline_table', 'kafka_table']
        mock_latest.return_value = mock_dataframe
        mock_build.return_value = [{'pipeline': 'p1', 'plant_name': 'plant1', 'table_name': 't1', 'topic': 'topic1'}]
        mock_kafka.return_value = mock_dataframe
        mock_health.return_value = mock_dataframe

        mock_spark.read.table.return_value = mock_dataframe
        mock_spark.createDataFrame.return_value = mock_dataframe

        monitoring_final_table_builder.process_consolidated_mapping(
            mock_config,
            'catalog.schema.output'
        )

        assert mock_get_output.call_count == 2
        mock_build.assert_called_once_with(mock_config)
        mock_spark.createDataFrame.assert_called_once()
        mock_kafka.assert_called_once()
        mock_health.assert_called_once()

        mock_dataframe.write.mode.assert_called_with('append')


def test_main(monkeypatch, mock_spark):
    """Test main function orchestrates the entire workflow."""
    inject_spark(monkeypatch, mock_spark)

    mock_config = {
        'plants': {},
        'pipelines': {}
    }

    with patch.object(monitoring_final_table_builder, 'load_config') as mock_load_config, \
            patch.object(monitoring_final_table_builder, 'get_output_table_name') as mock_get_output, \
            patch.object(monitoring_final_table_builder, 'create_monitoring_table') as mock_create, \
            patch.object(monitoring_final_table_builder, 'process_consolidated_mapping') as mock_process:
        mock_load_config.return_value = mock_config
        mock_get_output.return_value = 'catalog.schema.output_table'

        monitoring_final_table_builder.main()

        mock_load_config.assert_called_once_with("table_topic_config.yml")
        mock_get_output.assert_called_once_with(mock_config, config_key="mapping_output_table")
        mock_create.assert_called_once_with('catalog.schema.output_table')
        mock_process.assert_called_once_with(mock_config, 'catalog.schema.output_table')
