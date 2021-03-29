# -*- coding: utf-8 -*-
""" Unit tests for functions solace.py
"""

# 3rd party libraries
import pytest

# Own
import solace_rework


class TestSolaceInterface:
    @staticmethod
    def test_invalid_plant():
        with pytest.raises((KeyError, UnboundLocalError)):
            solace_rework.SolaceInterface("InvalidPlant")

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
        solace_instance = solace_rework.SolaceInterface(input_plant)
        assert solace_instance._vpn == expected_vpn
        assert solace_instance._solace_host == expected_host
        assert solace_instance._solace_port == expected_port
