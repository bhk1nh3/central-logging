""" This script is called by logstash frequently to extract meta information about
the health and status of the solace server and queues
"""

# standard python libraries
import os

# own dependencies
from plant_config import PLANT_CONFIGURATION_COLLECTION


class SolaceInterface:
    """ Abstracts Solace interaction """
    def __init__(self, plant: str) -> None:
        """ Initialize instance with plant configuration"""
        with PLANT_CONFIGURATION_COLLECTION[plant] as plant_conf:
            self._solace_port = plant_conf.solace_port
            self._vpn = plant_conf.vpn
            self._solace_host = plant_conf.solace_host
        self._user = os.environ["SOLACE_USER"]
        self._password = os.environ["SOLACE_PWD"]




