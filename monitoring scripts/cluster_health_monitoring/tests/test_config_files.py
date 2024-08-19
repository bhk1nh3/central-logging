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

    def test_config_files_exist(self):
        config_path = os.path.join(os.getcwd(), 'config')
        print(config_path)
        required_files = ["plant_config.py", "credentials.yml", "pip.conf", "cluster_crontab"]

        for filename in required_files:
            filepath = os.path.join(config_path, filename)
            self.assertTrue(os.path.isfile(filepath), f"{filename} is missing in the config directory")
