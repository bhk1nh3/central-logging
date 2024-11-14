"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import logging
import unittest
from unittest.mock import patch, MagicMock

from modules.teams_message_builder import (
    group_records_by_pipeline_and_cluster,
    filter_alerting_records,
    create_table,
    create_message_chunk,
    handle_message_size,
    send_reports_to_teams
)


class TestMonitoringScript(unittest.TestCase):
    """
    Unit tests for functions in the modules.teams_message_builder module.
    """

    def setUp(self):
        """
        Set up a mock Cluster instance and disable logging before each test.

        @return: None
        """
        logging.disable(logging.CRITICAL + 1)

    def tearDown(self):
        """
        Re-enable logging after each test.

        @return: None
        """
        logging.disable(logging.NOTSET)

    def test_group_records_by_pipeline_and_cluster(self):
        """
        Test the group_records_by_pipeline_and_cluster function.

        @return: None
        """
        records = [
            {"pipeline": "Pipeline1", "cluster": "ClusterA", "alerting_key": "yes", "alerting_reason": "Temporary"},
            {"pipeline": "Pipeline1", "cluster": "ClusterB", "alerting_key": "yes", "alerting_reason": "Temporary"},
            {"pipeline": "Pipeline2", "cluster": "ClusterB", "alerting_key": "yes", "alerting_reason": "Temporary"}
        ]
        result = group_records_by_pipeline_and_cluster(records)
        self.assertEqual(len(result), 2)
        self.assertIsInstance(result, dict)

    def test_filter_alerting_records(self):
        """
        Test the filter_alerting_records function.

        @return: None
        """
        records = [{"alerting_key": "yes", "alerting_reason": "Temporary issue"}]
        tmp_folder_records, other_alerting_records = filter_alerting_records(records)
        self.assertIsInstance(tmp_folder_records, list)
        self.assertIsInstance(other_alerting_records, list)

    def test_create_table(self):
        """
        Test the create_table function.

        @return: None
        """
        records = [{"name": "File1", "size": "100MB"}]
        table_output = create_table(records)
        self.assertIsInstance(table_output, str)

    def test_create_message_chunk(self):
        """
        Test the create_message_chunk function.

        @return: None
        """
        pipeline = "Pipeline1"
        cluster = "ClusterA"
        tmp_table = "TMP Table Data"
        alert_table = "Alert Table Data"
        result = create_message_chunk(pipeline, cluster, tmp_table, alert_table)
        self.assertIsInstance(result, str)

    def test_handle_message_size(self):
        """
        Test the handle_message_size function.

        @return: None
        """
        full_message_text = "Existing message text."
        message_chunk = "New message chunk that may increase size."
        max_size_bytes = 1024
        reports = []
        updated_full_message_text, updated_reports = handle_message_size(
            full_message_text, message_chunk, reports, max_size_bytes
        )
        self.assertIsInstance(updated_full_message_text, str)
        self.assertIsInstance(updated_reports, list)

    def test_send_reports_to_teams(self):
        """
        Test the send_reports_to_teams function using mocked requests.post and logger.

        @return: None
        """
        mock_post = MagicMock()
        mock_post.return_value.status_code = 200
        mock_post.return_value.text = "Success"
        with patch("modules.teams_message_builder.requests.post", mock_post):
            with patch("modules.teams_message_builder.logger") as mock_logger:
                reports = ["Report 1", "Report 2"]
                workflow_link = "http://example.com/webhook"
                proxy = {"http": "http://proxy.example.com"}
                send_reports_to_teams(reports, workflow_link, proxy)
                self.assertEqual(mock_post.call_count, 2)
                mock_post.assert_any_call(
                    workflow_link,
                    json={"text": "<strong>Report 1</strong>\n\n--------------\n\nReport 1"},
                    proxies=proxy
                )
                mock_post.assert_any_call(
                    workflow_link,
                    json={"text": "<strong>Report 2</strong>\n\n--------------\n\nReport 2"},
                    proxies=proxy
                )
                mock_logger.debug.assert_called()
