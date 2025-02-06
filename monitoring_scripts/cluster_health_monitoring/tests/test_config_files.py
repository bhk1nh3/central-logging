"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import os
import unittest


class TestConfigFilesPresence(unittest.TestCase):
    """Test case for verifying the presence of essential configuration files in the 'config' directory."""

    def test_config_files_exist(self):
        """
        Check that all required configuration files exist in the 'config' directory.
        The required files are:
        - plant_config.py
        - credentials.yml
        - pip.conf
        - cluster_crontab.crontab

        If any of these files are missing, the test will fail.
        """
        config_path = os.path.join(os.getcwd(), 'config')
        required_files = ["plant_config.py", "credentials.yml", "pip.conf", "cluster_crontab.crontab"]

        for filename in required_files:
            filepath = os.path.join(config_path, filename)
            self.assertTrue(os.path.isfile(filepath), f"{filename} is missing in the config directory")
