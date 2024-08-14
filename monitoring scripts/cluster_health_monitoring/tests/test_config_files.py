import unittest
import os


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
