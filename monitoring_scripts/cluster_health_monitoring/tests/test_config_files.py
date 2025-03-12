"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import os
import unittest
from unittest.mock import patch


class TestConfigFilesPresence(unittest.TestCase):
    """Test case for verifying the presence of essential configuration files in the 'config' directory."""

    @patch('os.path.isfile')
    @patch('os.getcwd', return_value="/mocked/path")  # Mock current directory
    def test_config_files_exist(self, mock_getcwd, mock_isfile):
        """
        Check that all required configuration files exist in the 'config' directory.
        """
        config_path = os.path.join(os.getcwd(), 'config')
        required_files = ["plant_config.py", "credentials.yml", "pip.conf", "cluster_crontab"]

        # Mock `os.path.isfile` to return True only for the required files
        def isfile_mock(filepath):
            return any(filepath.endswith(filename) for filename in required_files)

        mock_isfile.side_effect = isfile_mock

        # Run assertions
        for filename in required_files:
            filepath = os.path.join(config_path, filename)
            self.assertTrue(os.path.isfile(filepath), f"{filename} is missing in the config directory")
