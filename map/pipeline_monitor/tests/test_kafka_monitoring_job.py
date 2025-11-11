import pytest
import asyncio
import aiohttp
from unittest.mock import Mock, patch, MagicMock, AsyncMock, mock_open
from datetime import datetime, timedelta
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, DateType
import sys
import os

# Configure pytest-asyncio
pytest_plugins = ('pytest_asyncio',)

# Mock the logging_setup module before importing kafka_monitoring_job
sys.modules['logging_setup'] = MagicMock()

# Now import the module to test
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


def test_load_config_success():
    """Test successful configuration loading"""
    mock_yaml_content = """
output_table: x_ops_raw_structured.kafka_metrics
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

    with patch('builtins.open', mock_open(read_data=mock_yaml_content)), \
            patch('os.getcwd', return_value='/current/dir'), \
            patch('os.path.dirname', return_value='/parent/dir'):
        result = load_config("topics.yml")

        assert result["output_table"] == "x_ops_raw_structured.kafka_metrics"
        assert result["kafka_cluster_id"] == "lkc-rzkm91"
        assert "metrics" in result
        assert "plants" in result


def test_get_output_table_name_success():
    """Test successful output table name generation"""
    with patch.dict(os.environ, {"DATABRICKS_CATALOG_NAME": "test_catalog"}):
        config = {"output_table": "schema.table_name"}

        result = get_output_table_name(config)

        assert result == "test_catalog.schema.table_name"


def test_get_kafka_metrics_schema_success():
    """Test successful schema generation"""
    schema = get_kafka_metrics_schema()

    assert isinstance(schema, StructType)
    assert len(schema.fields) == 10
    assert schema.fields[0].name == "pipeline"
    assert schema.fields[1].name == "plant_name"
    assert schema.fields[2].name == "topic"
    assert schema.fields[3].name == "incoming_rate"
    assert isinstance(schema.fields[3].dataType, DoubleType)
    assert isinstance(schema.fields[8].dataType, TimestampType)
    assert isinstance(schema.fields[9].dataType, DateType)


@pytest.mark.asyncio
async def test_fetch_single_metric_success():
    """Test successful single metric fetch"""
    # Create proper async context manager mock
    mock_response = MagicMock()
    mock_response.status = 200
    mock_response.json = AsyncMock(return_value={
        "data": [{"value": 1048576}]  # 1 MB in bytes
    })

    # Create async context manager
    mock_context = AsyncMock()
    mock_context.__aenter__ = AsyncMock(return_value=mock_response)
    mock_context.__aexit__ = AsyncMock(return_value=None)

    # Create session mock
    mock_session = MagicMock()
    mock_session.post = MagicMock(return_value=mock_context)

    url = "https://api.test.com"
    payload = {"test": "payload"}
    headers = {"Content-Type": "application/json"}
    auth = aiohttp.BasicAuth("user", "pass")

    key, value = await fetch_single_metric(
        mock_session, url, payload, headers, auth, "incoming_rate", "test-topic"
    )

    assert key == "incoming_rate"
    assert value == 1.0  # 1 MB (1048576 bytes / 1024 / 1024)
    mock_session.post.assert_called_once()


@pytest.mark.asyncio
async def test_fetch_topic_metrics_success():
    """Test successful topic metrics fetch"""
    mock_session = AsyncMock()

    config = {
        "metrics": {
            "incoming_rate": "io.confluent.kafka.server/received_bytes",
            "outgoing_rate": "io.confluent.kafka.server/sent_bytes"
        },
        "max_retries": 3,
        "metric_delay": 0.01
    }

    current_time = datetime(2024, 1, 15, 10, 30, 0)

    with patch('map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job.fetch_single_metric',
               new_callable=AsyncMock) as mock_fetch:
        mock_fetch.side_effect = [
            ("incoming_rate", 10.5),
            ("outgoing_rate", 20.3)
        ]

        result = await fetch_topic_metrics(
            mock_session, "test-topic", "cluster-123", "interval",
            "https://api.test.com", aiohttp.BasicAuth("user", "pass"),
            config, "test-pipeline", "test-plant", current_time
        )

        assert result["pipeline"] == "test-pipeline"
        assert result["plant_name"] == "test-plant"
        assert result["topic"] == "test-topic"
        assert result["incoming_rate"] == 10.5
        assert result["outgoing_rate"] == 20.3
        assert result["processed_at"] == current_time
        assert result["date"] == current_time.date()


@pytest.mark.asyncio
async def test_fetch_all_metrics_success():
    """Test successful fetch of all metrics"""
    config = {
        "api_url": "https://api.test.com",
        "kafka_cluster_id": "cluster-123",
        "batch_size": 2,
        "batch_delay": 0.01,
        "plants": {
            "PlantA": "planta",
            "PlantB": "plantb"
        },
        "pipelines": {
            "Pipeline1": {
                "topics": [
                    {
                        "name": "topic.{plant}.test",
                        "exclude_plants": [],
                        "plant_specific": {}
                    }
                ]
            }
        }
    }

    current_time = datetime.now()
    interval = "2024-01-01T00:00:00Z/2024-01-01T01:00:00Z"
    auth = ("user", "pass")

    with patch('map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job.fetch_topic_metrics',
               new_callable=AsyncMock) as mock_fetch:
        mock_fetch.return_value = {
            "pipeline": "Pipeline1",
            "plant_name": "PlantA",
            "topic": "topic.planta.test",
            "incoming_rate": 10.0,
            "processed_at": current_time,
            "date": current_time.date()
        }

        results = await fetch_all_metrics(config, current_time, interval, auth)

        assert len(results) == 2  # 2 plants
        assert all(isinstance(r, dict) for r in results)
        assert all(r["pipeline"] == "Pipeline1" for r in results)


def test_run_async_success():
    """Test successful async coroutine execution"""

    async def sample_coro():
        await asyncio.sleep(0.01)
        return "success"

    result = run_async(sample_coro())

    assert result == "success"


def test_process_kafka_metrics_monitoring_success():
    """Test successful Kafka metrics monitoring process"""
    # Mock spark and dbutils as they would be in Databricks environment
    mock_spark = MagicMock()
    mock_dbutils = MagicMock()

    # Make them available globally as they would be in Databricks
    import builtins
    builtins.spark = mock_spark
    builtins.dbutils = mock_dbutils

    try:
        config = {
            "metrics": {
                "incoming_rate": "io.confluent.kafka.server/received_bytes"
            },
            "plants": {"PlantA": "planta"},
            "pipelines": {
                "Pipeline1": {
                    "topics": [{"name": "test.topic", "exclude_plants": [], "plant_specific": {}}]
                }
            }
        }
        output_table = "catalog.schema.table"

        mock_dbutils.secrets.get.side_effect = ["api_key", "api_secret"]

        mock_metrics = [
            {
                "pipeline": "test",
                "plant_name": "plant1",
                "topic": "topic1",
                "incoming_rate": 10.0,
                "outgoing_rate": 5.0,
                "received_records": 100.0,
                "sent_records": 95.0,
                "retained_bytes": 1024.0,
                "processed_at": datetime.now(),
                "date": datetime.now().date()
            }
        ]

        mock_df = MagicMock()
        mock_spark.createDataFrame.return_value = mock_df
        mock_write = MagicMock()
        mock_df.write = mock_write
        mock_write.format.return_value = mock_write
        mock_write.mode.return_value = mock_write
        mock_write.saveAsTable = MagicMock()

        # FIXED: Mock fetch_all_metrics instead of run_async
        with patch('map.pipeline_monitor.pipeline_monitor_scripts.kafka_monitoring_job.fetch_all_metrics',
                   new_callable=AsyncMock) as mock_fetch_all_metrics:
            mock_fetch_all_metrics.return_value = mock_metrics

            process_kafka_metrics_monitoring(config, output_table)

            mock_spark.createDataFrame.assert_called_once()
            mock_write.format.assert_called_with("delta")
            mock_write.mode.assert_called_with("append")
            mock_write.saveAsTable.assert_called_with(output_table)
            # Verify fetch_all_metrics was called through run_async
            mock_fetch_all_metrics.assert_called_once()

    finally:
        # Clean up global namespace
        if hasattr(builtins, 'spark'):
            delattr(builtins, 'spark')
        if hasattr(builtins, 'dbutils'):
            delattr(builtins, 'dbutils')


# if __name__ == "__main__":
#     pytest.main([__file__, "-v"])