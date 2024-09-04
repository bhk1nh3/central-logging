"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import base64
# 3rd party libraries
import os
import sys
from sys import platform

import pytest

current_path = os.getcwd().split("tests")[0]

if platform == "win32":
    current_path += r"cl_logstash\python_script"
else:
    current_path += r"cl_logstash/python_script"

sys.path.insert(0, current_path)

# Importing solace python modules
import plant_config
import solace_monitor
import solace_util


class TestSolaceInterface:

    @staticmethod
    def listToString(s):
        res_str = ""
        return res_str.join(s)

    @staticmethod
    def test_invalid_plant():
        with pytest.raises((KeyError, UnboundLocalError)):
            solace_monitor.SolaceInterface("InvalidPlant", "default")

    @staticmethod
    @pytest.mark.parametrize(
        "input_plant, input_vpn, expected_vpn, expected_host, expected_port",
        [
            ("clj", "default", "default", "cljvm00356.emea.bosch.com", "1082"),
            ("sz", "default", "default", "sz0vm00334.de.bosch.com", "1082"),
        ],
    )
    def test_initialize(
            input_plant: str, input_vpn: str, expected_vpn: str, expected_host: list, expected_port: str
    ):
        solace_instance = solace_monitor.SolaceInterface(input_plant, input_vpn)
        assert solace_instance._vpn == expected_vpn
        assert solace_instance._solace_host == expected_host
        assert solace_instance._solace_port == expected_port

    @pytest.fixture(autouse=True)
    def dummy_solace_pass_instance(self) -> None:
        self._dummy_pass_instance = solace_util.SolacePass()

    def test_dummy_solace_pass_fixture(self):
        assert base64.b64decode(self._dummy_pass_instance.get_pwd("dummy")).decode('utf-8') == "dummyPassword"

    @pytest.fixture(autouse=True)
    def dummy_solace_instance(self) -> None:
        self._dummy_instance = solace_monitor.SolaceInterface("dummy", "default", items_per_page=5)

    def test_dummy_fixture(self):
        assert self._dummy_instance._items_per_page == 5
        dummy_conf = plant_config.PLANT_CONFIGURATION_COLLECTION["dummy"]
        assert self._dummy_instance._solace_host == TestSolaceInterface.listToString(dummy_conf.solace_host)
        assert self._dummy_instance._solace_port == dummy_conf.solace_port
        assert self._dummy_instance._password == "dummyPassword"
