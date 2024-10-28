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
from modules.teams_message_builder import *

sample_records = [
    {'pipeline': 'Pipeline1', 'cluster': 'ClusterA', 'alerting_key': 'yes', 'alerting_reason': 'Temporary issue'},
    {'pipeline': 'Pipeline1', 'cluster': 'ClusterA', 'alerting_key': 'yes', 'alerting_reason': 'Permanent issue'},
    {'pipeline': 'Pipeline1', 'cluster': 'ClusterB', 'alerting_key': 'yes', 'alerting_reason': 'Temporary issue'},
    {'pipeline': 'Pipeline2', 'cluster': 'ClusterA', 'alerting_key': 'no', 'alerting_reason': 'Non-alert'},
    {'pipeline': 'Pipeline2', 'cluster': 'ClusterA', 'alerting_key': 'yes', 'alerting_reason': 'Temporary issue'},
]


class TestTeamsMessageModule(unittest.TestCase):

    def setUp(self):
        """
        Disable logging before each test.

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
        Test the grouping of records by pipeline and cluster.

        @return: None
        """
        grouped = group_records_by_pipeline_and_cluster(sample_records)
        assert len(grouped) == 2
        assert len(grouped['Pipeline1']['ClusterA']) == 2
        assert len(grouped['Pipeline1']['ClusterB']) == 1

    def test_filter_alerting_records(self):
        """
        Test filtering alerting records.

        @return: None
        """
        tmp_folder, other_alerting_records = filter_alerting_records(sample_records)
        assert len(tmp_folder) == 3
        assert len(other_alerting_records) == 1

    def test_create_table(self):
        """
        Test the creation of a table from records.

        @return: None
        """
        table = create_table(sample_records)

        assert "pipeline" not in table
        assert "alerting_key" not in table

        expected_contents = [
            'Temporary issue',
            'Permanent issue',
            'Non-alert'
        ]
        for content in expected_contents:
            assert content in table

    def test_create_message_chunk(self):
        """
        Test creating a message chunk for Teams.

        @return: None
        """
        message_chunk = create_message_chunk("Pipeline1", "ClusterA", "Temp Table", "Alert Table")
        assert "<strong>Pipeline: Pipeline1</strong>" in message_chunk
        assert "**Cluster: ClusterA**" in message_chunk
        assert "Temp Table" in message_chunk
        assert "Alert Table" in message_chunk

    def test_handle_message_size_within_limit(self):
        """
        Test handling of message size within the limit.

        @return: None
        """
        full_text = "Some text"
        message_chunk = "New chunk"
        reports = []
        max_size = 100

        new_full_text, new_reports = handle_message_size(full_text, message_chunk, reports, max_size)

        assert new_full_text == "Some textNew chunk"
        assert len(new_reports) == 0

    @patch('requests.post')
    def test_send_reports_to_teams(self, mock_post):
        """
        Test sending reports to Teams.

        @return: None
        """
        mock_post.return_value = MagicMock(status_code=200)
        reports = ["Report 1", "Report 2"]
        workflow_link = "http://fake_webhook"
        proxy = {}

        send_reports_to_teams(reports, workflow_link, proxy)
        assert mock_post.call_count == 2
        assert mock_post.call_args_list[0][0][0] == workflow_link
        assert mock_post.call_args_list[0][1]['json']['text'].startswith("<strong>Report 1</strong>")
