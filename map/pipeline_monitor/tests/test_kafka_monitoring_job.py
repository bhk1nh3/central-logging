"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import pytest
import asyncio
import aiohttp
from unittest.mock import MagicMock, AsyncMock, patch, mock_open
from datetime import datetime
import sys
import os
from pyspark.sql.types import StructType, DoubleType, TimestampType, DateType

pytest_plugins = ('pytest_asyncio',)
sys.modules['logging_setup'] = MagicMock()

from map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job import (
    load_config,
    get_output_table_name,
    get_kafka_metrics_schema,
    fetch_single_metric,
    fetch_topic_metrics,
    fetch_all_metrics,
    run_async,
    process_kafka_metrics_monitoring
)


@pytest.fixture
def mock_spark():
    """Mock Spark object for Databricks."""
    spark_mock = MagicMock()
    spark_mock.sql = MagicMock()
    spark_mock.read.table = MagicMock()
    spark_mock.createDataFrame = MagicMock()
    return spark_mock


@pytest.fixture
def mock_dataframe_chain():
    """Reusable mock DataFrame with full write chain."""
    mock_df = MagicMock()
    # Transformation chain
    mock_df.filter.return_value = mock_df
    mock_df.select.return_value = mock_df
    mock_df.groupBy.return_value = mock_df
    mock_df.join.return_value = mock_df

    # Write chain
    mock_write = MagicMock()
    mock_write.format.return_value = mock_write
    mock_write.mode.return_value = mock_write
    mock_write.option.return_value = mock_write
    mock_write.saveAsTable = MagicMock()
    mock_df.write = mock_write

    return mock_df


def inject_spark_and_dbutils(monkeypatch, mock_spark):
    """Inject Spark and dbutils into module globals."""
    monkeypatch.setitem(process_kafka_metrics_monitoring.__globals__, 'spark', mock_spark)
    mock_dbutils = MagicMock()
    monkeypatch.setitem(process_kafka_metrics_monitoring.__globals__, 'dbutils', mock_dbutils)
    return mock_dbutils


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


def test_get_output_table_name_success():
    """Test output table name generation."""
    with patch.dict(os.environ, {"DATABRICKS_CATALOG_NAME": "test_catalog"}):
        config = {"kafka_monitoring_output": "schema.table_name"}
        result = get_output_table_name(config)
        assert result == "test_catalog.schema.table_name"


def test_get_kafka_metrics_schema_success():
    """Test Kafka metrics schema generation."""
    schema = get_kafka_metrics_schema()
    assert isinstance(schema, StructType)
    assert len(schema.fields) == 10
    assert schema.fields[3].name == "incoming_rate"
    assert isinstance(schema.fields[3].dataType, DoubleType)
    assert isinstance(schema.fields[8].dataType, TimestampType)
    assert isinstance(schema.fields[9].dataType, DateType)


@pytest.mark.asyncio
async def test_fetch_single_metric_success():
    """Test single metric fetch."""
    mock_response = MagicMock()
    mock_response.status = 200
    mock_response.json = AsyncMock(return_value={"data": [{"value": 1048576}]})

    mock_context = AsyncMock()
    mock_context.__aenter__ = AsyncMock(return_value=mock_response)
    mock_context.__aexit__ = AsyncMock(return_value=None)

    mock_session = MagicMock()
    mock_session.post = MagicMock(return_value=mock_context)

    key, value = await fetch_single_metric(
        mock_session, "https://api.test.com", {"test": "payload"},
        {"Content-Type": "application/json"}, aiohttp.BasicAuth("user", "pass"),
        "incoming_rate", "test-topic"
    )

    assert key == "incoming_rate"
    assert value == 1.0
    mock_session.post.assert_called_once()


@pytest.mark.asyncio
async def test_fetch_topic_metrics_success():
    """Test fetch topic metrics."""
    mock_session = AsyncMock()
    config = {"metrics": {"incoming_rate": "metric1", "outgoing_rate": "metric2"}, "max_retries": 3, "metric_delay": 0.01}
    now = datetime(2024, 1, 15, 10, 30, 0)

    with patch('map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job.fetch_single_metric',
               new_callable=AsyncMock) as mock_fetch:
        mock_fetch.side_effect = [("incoming_rate", 10.5), ("outgoing_rate", 20.3)]
        result = await fetch_topic_metrics(
            mock_session, "test-topic", "cluster-123", "interval",
            "https://api.test.com", aiohttp.BasicAuth("user", "pass"),
            config, "test-pipeline", "test-plant", now
        )
        assert result["pipeline"] == "test-pipeline"
        assert result["plant_name"] == "test-plant"
        assert result["incoming_rate"] == 10.5
        assert result["outgoing_rate"] == 20.3
        assert result["processed_at"] == now
        assert result["date"] == now.date()


# @pytest.mark.asyncio
# async def test_fetch_all_metrics_success():
#     """Test fetch all metrics for multiple plants."""
#     kafka_config = {
#         "api_url": "https://api.test.com",
#         "kafka_cluster_id": "cluster-123",
#         "batch_size": 2,
#         "batch_delay": 0.01,
#         "plants": {"PlantA": "planta", "PlantB": "plantb"},
#         "pipelines": {"Pipeline1": {"topics": [{"name": "topic.{plant}.test", "exclude_plants": [], "plant_specific": {}}]}}
#     }
#     now = datetime.now()
#     interval = "2024-01-01T00:00:00Z/2024-01-01T01:00:00Z"
#     auth = ("user", "pass")
#
#     with patch('map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job.fetch_topic_metrics',
#                new_callable=AsyncMock) as mock_fetch:
#         mock_fetch.return_value = {
#             "pipeline": "Pipeline1",
#             "plant_name": "PlantA",
#             "topic": "topic.planta.test",
#             "incoming_rate": 10.0,
#             "processed_at": now,
#             "date": now.date()
#         }
#         results = await fetch_all_metrics(kafka_config, now, interval, auth)
#         assert len(results) == 2
#         assert all(r["pipeline"] == "Pipeline1" for r in results)


def test_run_async_success():
    """Test run_async wrapper."""
    async def sample_coro():
        await asyncio.sleep(0.01)
        return "success"
    result = run_async(sample_coro())
    assert result == "success"


def test_process_kafka_metrics_monitoring_success(mock_spark, mock_dataframe_chain, monkeypatch):
    """Test Kafka metrics monitoring with Spark and dbutils mocking."""
    mock_dbutils = inject_spark_and_dbutils(monkeypatch, mock_spark)
    mock_dbutils.secrets.get.side_effect = ["api_key", "api_secret"]

    mock_spark.createDataFrame.return_value = mock_dataframe_chain

    config = {
        "metrics": {"incoming_rate": "metric1"},
        "plants": {"PlantA": "planta"},
        "pipelines": {"Pipeline1": {"topics": [{"name": "test.topic", "exclude_plants": [], "plant_specific": {}}]}}
    }
    output_table = "catalog.schema.table"

    with patch('map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job.fetch_all_metrics',
               new_callable=AsyncMock) as mock_fetch_all:
        mock_fetch_all.return_value = [
            {
                "pipeline": "Pipeline1",
                "plant_name": "PlantA",
                "topic": "test.topic",
                "incoming_rate": 10.0,
                "processed_at": datetime.now(),
                "date": datetime.now().date()
            }
        ]

        process_kafka_metrics_monitoring(config, output_table)

        mock_spark.createDataFrame.assert_called_once()
        mock_dataframe_chain.write.format.assert_called_with("delta")
        mock_dataframe_chain.write.mode.assert_called_with("append")
        mock_dataframe_chain.write.saveAsTable.assert_called_with(output_table)
        mock_fetch_all.assert_called_once()
