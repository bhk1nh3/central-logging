# -*- coding: utf-8 -*-
""" Unit tests for functions solace.py
"""

# 3rd party libraries
import os
import pytest

# Own
import plant_config
import solace_monitor


class TestSolaceInterface:
    @staticmethod
    def test_invalid_plant():
        with pytest.raises((KeyError, UnboundLocalError)):
            solace_monitor.SolaceInterface("InvalidPlant")

    @staticmethod
    @pytest.mark.parametrize(
        "input_plant, expected_vpn, expected_host, expected_port",
        [
            ("si", "default", "si0vm02909.de.bosch.com", "1082"),
            ("sz", "default", "sz0vm292.de.bosch.com", "1082"),
        ],
    )
    def test_initialize(
        input_plant: str, expected_vpn: str, expected_host: str, expected_port: str
    ):
        solace_instance = solace_monitor.SolaceInterface(input_plant)
        assert solace_instance._vpn == expected_vpn
        assert solace_instance._solace_host == expected_host
        assert solace_instance._solace_port == expected_port

    @pytest.fixture(autouse=True)
    def dummy_solace_instance(self) -> None:
        os.environ["SOLACE_USER"] = "dummyuser"
        os.environ["SOLACE_PASSWORD"] = "dummypassword"
        self._dummy_instance = solace_monitor.SolaceInterface("dummy", items_per_page=5)

    def test_dummy_fixture(self):
        assert self._dummy_instance._password == "dummypassword"
        assert self._dummy_instance._user == "dummyuser"
        assert self._dummy_instance._items_per_page == 5
        dummy_conf = plant_config.PLANT_CONFIGURATION_COLLECTION["dummy"]
        assert self._dummy_instance._vpn == dummy_conf.vpn
        assert self._dummy_instance._solace_host == dummy_conf.solace_host
        assert self._dummy_instance._solace_port == dummy_conf.solace_port
