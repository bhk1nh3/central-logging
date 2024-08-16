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

    def setUp(self):
        # Define the path to the config folder
        self.config_folder = os.path.join(os.getcwd(), 'config')

    def test_cluster_crontab_presence(self):
        self.assertTrue(os.path.isfile(os.path.join(self.config_folder, 'cluster_crontab')),
                        "Missing cluster_crontab file")

    def test_credentials_file_presence(self):
        self.assertTrue(os.path.isfile(os.path.join(self.config_folder, 'credentials.yml')),
                        "Missing credentials.yml file")

    def test_pip_conf_file_presence(self):
        self.assertTrue(os.path.isfile(os.path.join(self.config_folder, 'pip.conf')), "Missing pip.conf file")

    def test_plant_config_file_presence(self):
        self.assertTrue(os.path.isfile(os.path.join(self.config_folder, 'plant_config.py')),
                        "Missing plant_config.py file")

    def test_requirements_file_presence(self):
        self.assertTrue(os.path.isfile(os.path.join(self.config_folder, 'requirements.txt')),
                        "Missing requirements.txt file")
