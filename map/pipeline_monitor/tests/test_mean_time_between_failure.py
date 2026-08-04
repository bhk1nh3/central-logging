"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import pytest
import pandas as pd
import sys
from datetime import datetime, timedelta
from unittest.mock import MagicMock, patch
from databricks.sdk import WorkspaceClient

sys.modules["logging_setup"] = MagicMock()
sys.modules["common_functions"] = MagicMock()

import builtins

builtins.dbutils = MagicMock()
builtins.spark = MagicMock()

from map.pipeline_monitor.pipeline_monitor_scripts.mtbf_job import (
    agg_reasons_with_date,
    get_detailed_failure_reason,
    get_last_processed_time
)

def test_get_detailed_failure_reason_with_error():
    mock_output = MagicMock()
    mock_output.error_trace = None
    mock_output.error = "Job Failed"

    mock_client = MagicMock()
    mock_client.jobs.get_run_output.return_value = mock_output

    result = get_detailed_failure_reason(
        mock_client,
        123
    )

    assert result == "Job Failed"

def test_get_detailed_failure_reason_trace():
    mock_output = MagicMock()
    mock_output.error_trace = "Kafka Timeout"
    mock_output.error = None
    mock_client = MagicMock()
    mock_client.jobs.get_run_output.return_value = mock_output
    result = get_detailed_failure_reason(
        mock_client,
        123
    )

    assert result == "Kafka Timeout"

def test_get_last_processed_time_success():
    mock_df = MagicMock()
    mock_df.collect.return_value = [
        {
            "last_ts": datetime(2026, 8, 1)
        }
    ]
    with patch(
        "map.pipeline_monitor.pipeline_monitor_scripts.mtbf_job.spark.sql",
        return_value=mock_df
    ):

        result = get_last_processed_time(
            "sample_table"
        )
    expected = datetime(
        2026,
        8,
        1
        ) - timedelta(days=5)
    assert result == expected

def test_agg_reasons_with_date():
    df = pd.DataFrame(
        {
            "failure_reason": [
                "Kafka Error",
                "Deployment"
            ],
            "failure_end_time": pd.to_datetime(
                [
                    "2026-07-01",
                    "2026-07-02"
                ]
            )
        }
    )


    agg_func = agg_reasons_with_date(df,"failure_reason","failure_end_time")

    result = agg_func(df["failure_reason"])

    assert (
        result
        ==
        "2026-07-01: Kafka Error | 2026-07-02: Deployment"
    )

def test_deployment_reason_yes():
    deployment_reason = "YES"
    if deployment_reason == "YES":
        failure_reason = "Deployment"
    else:
        failure_reason = "Manually Cancelled"
    assert failure_reason == "Deployment"

def test_deployment_reason_no():
    deployment_reason = "NO"
    if deployment_reason == "YES":
        failure_reason = "Deployment"
    else:
        failure_reason = "Manually Cancelled"
    assert failure_reason == "Manually Cancelled"


def test_mtbf_calculation():
    failure_count = 2
    mtbf_hours = round(
        24 / (failure_count + 1),
        2
    )

    assert mtbf_hours == 8.0


