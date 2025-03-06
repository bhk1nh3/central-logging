"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import logging
import unittest

import pendulum
from modules.cluster_functions import Cluster

test_data = {'name_nodes': ['htv043l.emea.bosch.com', 'htv044l.emea.bosch.com'], 'timezone': 'Europe/Budapest'}


class TestCluster(unittest.TestCase):

    def setUp(self):
        """
        Set up a mock Cluster instance and disable logging before each test.

        @return: None
        """
        logging.disable(logging.CRITICAL + 1)
        self.cluster_name = 'HtvP'
        self.cluster = Cluster(self.cluster_name)

    def tearDown(self):
        """
        Re-enable logging after each test.

        @return: None
        """
        logging.disable(logging.NOTSET)

    def test_get_webhdfs_urls(self):
        """
        Test the get_webhdfs_urls method.

        @return: None
        """
        self.cluster.common_cluster_vars = {'name_node_port': 14000}

        expected_urls = ['https://htv043l.emea.bosch.com:14000',
                         'https://htv044l.emea.bosch.com:14000']
        urls = self.cluster.get_webhdfs_urls()
        self.assertEqual(urls, expected_urls)

    def test_get_timezone(self):
        """
        Test the get_timezone method.

        @return: None
        """
        expected_timezone = 'Europe/Budapest'
        timezone = self.cluster.get_timezone()
        self.assertEqual(timezone, expected_timezone)

    def test_get_cur_local_timestamp(self):
        """
        Test that the current timestamp is converted properly to the local timezone.

        @return: None
        """
        result = self.cluster.get_cur_local_timestamp()

        expected_timestamp = pendulum.now(pendulum.timezone('Europe/Budapest'))

        self.assertTrue(result.in_tz('Europe/Budapest'), expected_timestamp)
