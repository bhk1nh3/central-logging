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
from pyspark.sql.types import StructType, DoubleType, IntegerType, TimestampType, DateType

pytest_plugins = ('pytest_asyncio',)
sys.modules['logging_setup'] = MagicMock()
sys.modules['common_functions'] = MagicMock()

from map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job import (
    get_kafka_metrics_schema,
    fetch_single_metric,
    fetch_topic_metrics,
    fetch_all_metrics,
    run_async,
    process_kafka_metrics_monitoring,
    consume_kafka_by_header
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


def test_get_kafka_metrics_schema_success():
    """Test Kafka metrics schema generation."""
    schema = get_kafka_metrics_schema()
    assert isinstance(schema, StructType)
    assert len(schema.fields) == 11
    assert schema.fields[3].name == "incoming_rate"
    assert isinstance(schema.fields[3].dataType, DoubleType)
    assert schema.fields[8].name == "threshold_minutes"
    assert isinstance(schema.fields[8].dataType, IntegerType)
    assert isinstance(schema.fields[9].dataType, TimestampType)
    assert isinstance(schema.fields[10].dataType, DateType)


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
async def test_fetch_single_metric_timeout():
    """Test timeout handling."""

    mock_session = MagicMock()
    mock_session.post.side_effect = asyncio.TimeoutError()

    key, value = await fetch_single_metric(
        mock_session,
        "https://api.test.com",
        {},
        {},
        aiohttp.BasicAuth("user", "pass"),
        "incoming_rate",
        "test-topic",
        max_retries=1
    )

    assert key == "incoming_rate"
    assert value is None

@pytest.mark.asyncio
async def test_fetch_single_metric_empty_data():
    """Test empty API response."""

    mock_response = MagicMock()
    mock_response.status = 200
    mock_response.json = AsyncMock(return_value={"data": []})

    mock_context = AsyncMock()
    mock_context.__aenter__.return_value = mock_response
    mock_context.__aexit__.return_value = None

    mock_session = MagicMock()
    mock_session.post.return_value = mock_context

    key, value = await fetch_single_metric(
        mock_session,
        "https://api.test.com",
        {},
        {},
        aiohttp.BasicAuth("user", "pass"),
        "incoming_rate",
        "test-topic"
    )

    assert key == "incoming_rate"
    assert value is None

@pytest.mark.asyncio
async def test_fetch_single_metric_value_none():
    """Test API response with None value."""

    mock_response = MagicMock()
    mock_response.status = 200
    mock_response.json = AsyncMock(
        return_value={"data": [{"value": None}]}
    )

    mock_context = AsyncMock()
    mock_context.__aenter__.return_value = mock_response
    mock_context.__aexit__.return_value = None

    mock_session = MagicMock()
    mock_session.post.return_value = mock_context

    key, value = await fetch_single_metric(
        mock_session,
        "https://api.test.com",
        {},
        {},
        aiohttp.BasicAuth("user", "pass"),
        "incoming_rate",
        "test-topic"
    )

    assert key == "incoming_rate"
    assert value is None


@pytest.mark.asyncio
async def test_fetch_topic_metrics_success():
    """Test fetch topic metrics."""
    mock_session = AsyncMock()
    config = {"metrics": {"incoming_rate": "metric1", "outgoing_rate": "metric2"}, "max_retries": 3,
              "metric_delay": 0.01}
    now = datetime(2024, 1, 15, 10, 30, 0)

    with patch('map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job.fetch_single_metric',
               new_callable=AsyncMock) as mock_fetch:
        mock_fetch.side_effect = [("incoming_rate", 10.5), ("outgoing_rate", 20.3)]
        result = await fetch_topic_metrics(
            mock_session, "test-topic", "cluster-123", "interval",
            "https://api.test.com", aiohttp.BasicAuth("user", "pass"),
            config, "test-pipeline", "test-plant", now ,60
        )
        assert result["pipeline"] == "test-pipeline"
        assert result["plant_name"] == "test-plant"
        assert result["incoming_rate"] == 10.5
        assert result["outgoing_rate"] == 20.3
        assert result["threshold_minutes"] == 60
        assert result["processed_at"] == now
        assert result["date"] == now.date()


@pytest.mark.asyncio
async def test_fetch_all_metrics_success():
    """Test fetch all metrics for multiple plants and topics."""

    config = {
        "plants": {
            "PlantA": {"sap_plant_id": "0001", "kafka_name": "planta"},
            "PlantB": {"sap_plant_id": "0002", "kafka_name": "plantb"}
        },
        "pipelines": {
            "Pipeline1": {
                "tables": [
                    {
                        "table": "test.table1",
                        "topic": "topic.{plant}.test",
                        "exclude_plants": [],
                        "plant_specific": {}
                    }
                ]
            }
        },
        "kafka_config": {
            "api_url": "https://api.test.com",
            "kafka_cluster_id": "cluster-123",
            "batch_size": 2,
            "batch_delay": 0.01,
            "max_retries": 3,
            "metric_delay": 0.01,
            "metrics": {
                "incoming_rate": "io.confluent.kafka.server/received_bytes",
                "outgoing_rate": "io.confluent.kafka.server/sent_bytes",
                "received_records": "io.confluent.kafka.server/received_records",
                "sent_records": "io.confluent.kafka.server/sent_records",
                "retained_bytes": "io.confluent.kafka.server/retained_bytes"
            }
        }
    }

    now = datetime.now()
    interval = "2024-01-01T00:00:00Z/2024-01-01T01:00:00Z"
    auth = ("user", "pass")

    with patch(
            'map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job.normalize_pipeline_config') as mock_normalize, \
            patch('map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job.fetch_topic_metrics',
                  new_callable=AsyncMock) as mock_fetch:
        mock_normalize.return_value = [
            {
                "table": "test.table1",
                "topic": "topic.{plant}.test",
                "exclude_plants": [],
                "plant_specific": {}
            }
        ]

        mock_fetch.side_effect = [
            {
                "pipeline": "Pipeline1",
                "plant_name": "PlantA",
                "topic": "topic.planta.test",
                "incoming_rate": 10.0,
                "outgoing_rate": 5.0,
                "received_records": 100.0,
                "sent_records": 50.0,
                "retained_bytes": 1024.0,
                "threshold_minutes": 60,
                "processed_at": now,
                "date": now.date()
            },
            {
                "pipeline": "Pipeline1",
                "plant_name": "PlantB",
                "topic": "topic.plantb.test",
                "incoming_rate": 15.0,
                "outgoing_rate": 7.5,
                "received_records": 150.0,
                "sent_records": 75.0,
                "retained_bytes": 2048.0,
                "threshold_minutes": 60,
                "processed_at": now,
                "date": now.date()
            }
        ]

        results = await fetch_all_metrics(config, now, interval, auth)

        assert len(results) == 2, f"Expected 2 results, got {len(results)}"
        assert all(r["pipeline"] == "Pipeline1" for r in results), "All results should be from Pipeline1"

        # Verify PlantA metrics
        plant_a_result = next(r for r in results if r["plant_name"] == "PlantA")
        assert plant_a_result["topic"] == "topic.planta.test"
        assert plant_a_result["incoming_rate"] == 10.0
        assert plant_a_result["received_records"] == 100.0
        assert mock_fetch.call_count == 2

@pytest.mark.asyncio
async def test_fetch_all_metrics_shared_topic():
    """Test shared_topic branch."""

    config = {
        "plants": {
            "PlantA": {
                "sap_plant_id": "0001",
                "kafka_name": "planta"
            }
        },
        "pipelines": {
            "Pipeline1": {
                "shared_topic": True,
                "tables": [
                    {
                        "topic": "shared.topic",
                        "threshold_minutes": 30
                    }
                ]
            }
        },
        "kafka_config": {
            "api_url": "https://api.test.com",
            "kafka_cluster_id": "cluster-123",
            "batch_size": 1,
            "batch_delay": 0,
            "metrics": {}
        }
    }

    now = datetime.now()

    with patch(
        'map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job.fetch_topic_metrics',
        new_callable=AsyncMock
    ) as mock_fetch:

        mock_fetch.return_value = {
            "pipeline": "Pipeline1",
            "plant_name": "__shared__",
            "topic": "shared.topic",
            "incoming_rate": 10,
            "processed_at": now,
            "date": now.date()
        }

        result = await fetch_all_metrics(
            config,
            now,
            "interval",
            ("user", "pass")
        )

        assert len(result) == 1
        assert result[0]["plant_name"] == "__shared__"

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
        "plants": {
            "PlantA": {
                "sap_plant_id": "0001",
                "kafka_name": "planta"
            }
        },
        "pipelines": {"Pipeline1": {"topics": [{"name": "test.topic", "exclude_plants": [], "plant_specific": {}}]}}
    }
    output_table = "catalog.schema.table"

    with patch(
        'map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job.fetch_all_metrics',
        new_callable=AsyncMock
    ) as mock_fetch_all, \
         patch(
             'map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job.consume_kafka_by_header',
             return_value={}
         ):
        mock_fetch_all.return_value = [
            {
                "pipeline": "Pipeline1",
                "plant_name": "PlantA",
                "topic": "test.topic",
                "incoming_rate": 10.0,
                "threshold_minutes": 60,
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


def test_consume_kafka_by_header_no_header_key():
    """Test pipeline without header_key."""
    config = {
        "pipelines": {
            "TEST": {}
        },
        "kafka_config": {}
    }
    result = consume_kafka_by_header(
        config,
        "TEST"
    )
    assert result == {}


def test_process_kafka_metrics_monitoring_no_metrics(mock_spark,mock_dataframe_chain, monkeypatch):
    """Test no metrics returned."""

    mock_dbutils = inject_spark_and_dbutils(
        monkeypatch,
        mock_spark
    )
    mock_dbutils.secrets.get.side_effect = [
        "api_key",
        "api_secret"
    ]
    config = {
        "plants": {},
        "pipelines": {}
    }
    with patch(
        'map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job.fetch_all_metrics',
        new_callable=AsyncMock
    ) as mock_fetch_all, \
         patch(
             'map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job.consume_kafka_by_header',
             return_value={}
         ):

        mock_fetch_all.return_value = []

        process_kafka_metrics_monitoring(
            config,
            "catalog.schema.table"
        )

        mock_spark.createDataFrame.assert_not_called()

def test_process_kafka_metrics_monitoring_with_header_stats(
    mock_spark,
    mock_dataframe_chain,
    monkeypatch
):
    """Test processing when header stats are available."""

    mock_dbutils = inject_spark_and_dbutils(
        monkeypatch,
        mock_spark
    )

    mock_dbutils.secrets.get.side_effect = [
        "api_key",
        "api_secret"
    ]

    mock_spark.createDataFrame.return_value = mock_dataframe_chain

    now = datetime.now()

    config = {
        "plants": {
            "PlantA": {
                "sap_plant_id": "0001",
                "kafka_name": "planta"
            }
        },
        "pipelines": {
            "Pipeline1": {
                "tables": [
                    {
                        "threshold_minutes": 60
                    }
                ]
            }
        }
    }

    with patch(
        'map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job.fetch_all_metrics',
        new_callable=AsyncMock
    ) as mock_fetch_all, \
         patch(
             'map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job.consume_kafka_by_header'
         ) as mock_header:

        mock_header.return_value = {
            "0001": {
                "count": 100,
                "bytes": 1000
            }
        }

        mock_fetch_all.return_value = [
            {
                "pipeline": "Pipeline1",
                "plant_name": "__shared__",
                "topic": "shared.topic",
                "incoming_rate": 10.0,
                "outgoing_rate": 5.0,
                "sent_records": 50.0,
                "retained_bytes": 100.0,
                "processed_at": now
            }
        ]

        process_kafka_metrics_monitoring(
            config,
            "catalog.schema.table"
        )

        mock_spark.createDataFrame.assert_called()


def test_consume_kafka_by_header_exception():
    """Test Kafka read exception."""

    config = {
        "pipelines": {
            "TEST": {
                "header_key": "plant",
                "tables": [
                    {
                        "topic": "topic"
                    }
                ]
            }
        },
        "kafka_config": {
            "secret_scope": "scope",
            "api_key": "key",
            "api_secret": "secret",
            "bootstrap_servers": "server",
            "security_protocol": "SSL",
            "sasl_mechanism": "PLAIN"
        }
    }

    with patch(
        'map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job.dbutils'
    ) as mock_dbutils, \
         patch(
            'map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job.spark'
         ) as mock_spark:

        mock_dbutils.secrets.get.return_value = "dummy"

        mock_spark.read.format.return_value.option.return_value.option.return_value.option.return_value.option.return_value.option.return_value.option.return_value.option.return_value.load.side_effect = Exception(
            "Kafka error"
        )

        result = consume_kafka_by_header(
            config,
            "TEST"
        )

        assert result == {}