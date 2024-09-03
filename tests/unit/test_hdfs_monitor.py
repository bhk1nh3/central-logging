"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

# 3rd party libraries
import os
import sys

import pytest
import yaml

# adding the smt merger script folder to sys path for accessing the file
currentdir = os.getcwd()
hdfs_path = currentdir + r"\hdfs_monitoring"
sys.path.insert(0, hdfs_path)
print("Directory path:", hdfs_path)

from main_hdfs_monitoring import *


class Testing_class:
    @staticmethod
    @pytest.mark.parametrize(
        "pipeline,host,data_transfer,cluster,database",
        [
            ("mes", "brgvm00185.emea.bosch.com", "False", "BrgP", ["brgmes4"]),
            ("smt", "an0vm004.de.bosch.com", "False", "AnP", ["smt"]),
        ],
    )
    def test_initialize(
            pipeline: str, cluster: str, data_transfer: bool, host: str, database: list
    ):
        test_instance = HDFS_monitor(pipeline, data_transfer, cluster)
        assert test_instance._config['host'] == host
        assert test_instance._config[test_instance._pipeline] == database

    @pytest.fixture(autouse=True)
    def dummy_test_instance(self) -> None:
        self._dummy_instance = HDFS_monitor("mes", True, "AnP")

    def test_dummy_fixture(self):
        with open(hdfs_path + r'\dir_path.yml', 'r') as file:
            hdfsconnfig = yaml.safe_load(file)
            host = hdfsconnfig['clusters']['AnP']['host']
            db = hdfsconnfig['clusters']['AnP']['mes']
        assert self._dummy_instance._config['host'] == host
        assert self._dummy_instance._config[self._dummy_instance._pipeline] == db
