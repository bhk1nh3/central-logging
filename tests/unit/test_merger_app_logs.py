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
spark_path = currentdir + r"\spark_batch_monitoring\smt_merger_log_monitoring"
sys.path.insert(0, spark_path)
print("Directory path:", spark_path)

# Own

from spark_merger_job_logs import *


class Testing_class:

    @staticmethod
    @pytest.mark.parametrize("cluster, host, applications",
                             [("HtvP", "htvvm285.emea.bosch.com",
                               ["HTVP.main.smt.parquet.merger.conf", "HTVP.main.spi.text.merger.conf",
                                "HTVP.main.spi.parquet.merger.conf", "HTVP.main.smt.ndm.parquet.merger.conf"])])
    def test_initialize(
            cluster: str, host: str, applications: list):
        test_instance = Spark_Merger(cluster)
        assert test_instance._host == host
        assert test_instance._applications == applications

    @pytest.fixture(autouse=True)
    def dummy_test_instance(self) -> None:
        self._dummy_instance = Spark_Merger("CljP")

    def test_dummy_fixture(self):
        with open(spark_path + '\input.yml', 'r') as file:
            hdfsconnfig = yaml.safe_load(file)
        config = hdfsconnfig['clusters']
        print(config)

        assert self._dummy_instance._host == config['CljP']['host']
        assert self._dummy_instance._applications == config['CljP']['applications']
