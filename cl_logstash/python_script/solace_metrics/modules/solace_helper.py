"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import base64
import requests
from requests.auth import HTTPBasicAuth

from config.logging_setup import setup_logging
from utils.solace_util import SolacePass
from config.plant_config import PLANT_CONFIGURATION_COLLECTION

logger = setup_logging(console_output=False)


def _initialize_credentials(plant: str) -> [str, str]:
    """
    Initialize Solace credentials for the specified plant.

    @param plant: The plant identifier used to fetch the corresponding Solace credentials.
    @return: None
    """
    logger.debug("Initializing Solace credentials for plant: %s", plant)
    solace_pass = SolacePass()
    user = base64.b64decode(solace_pass.user).decode('utf-8')
    password = base64.b64decode(solace_pass.get_pwd(plant)).decode('utf-8')
    logger.info("Solace credentials initialized successfully for plant: %s", plant)
    return user, password


def _initialize_plant_configuration(plant: str, vpn: str, user: str, password: str) -> [str, str, str]:
    """
    Initialize plant-specific configuration for Solace monitoring.

    @param plant: The plant identifier for retrieving its configuration.
    @param vpn: The VPN identifier to use in the configuration.
    @return: None
    @raises KeyError: If no configuration is available for the specified plant.
    """
    logger.debug("Initializing configuration for plant: %s with VPN: %s", plant, vpn)

    try:
        plant_conf = PLANT_CONFIGURATION_COLLECTION[plant]
    except KeyError as e:
        logger.error("No configuration available for plant: %s", plant)
        raise KeyError(f"No configuration available for plant {plant}") from e
    else:
        solace_port = plant_conf.solace_port
        vpn = vpn
        cluster = plant_conf.cluster
        solace_host = _active_solace_host(plant_conf.solace_host, user, password)
        logger.info("Configuration initialized for plant: %s, VPN: %s, with active host: %s", plant, vpn,
                    solace_host)
        return solace_port, cluster, solace_host


def _active_solace_host(host_list: list, user: str, password: str) -> str:
    """
    Determine the active Solace host from a list of available hosts.

    @param host_list: A list of host IPs or domain names. The primary host should be the first item.
    @return: The active Solace host as a string.
    """
    logger.debug("Determining active Solace host from host list: %s", host_list)
    active_solace_host = host_list[0]

    if len(host_list) == 2:
        health_check_url = f"http://{active_solace_host}:5550/health-check/direct-active"
        try:
            active_response = requests.get(
                health_check_url, auth=HTTPBasicAuth(user, password), verify=False)
            logger.info("Health check response for primary host %s: %d", active_solace_host,
                        active_response.status_code)
            if active_response.status_code != 200:
                active_solace_host = host_list[1]
                logger.info("Primary host inactive; switched to secondary host: %s", active_solace_host)
        except requests.RequestException as e:
            active_solace_host = host_list[1]
            logger.warning("Failed health check for primary host %s, error: %s. Using secondary host: %s",
                           host_list[0], str(e), active_solace_host)
        return active_solace_host
    elif len(host_list) == 1:
        logger.info("Single host configuration detected. Using host: %s", active_solace_host)
        return active_solace_host


def _query_server_metrics(url, user, password):
    """
    Query the Solace server for relevant metrics using the SEMP API.

    @return: The response object containing the server's metrics.
    @raises SystemExit: If a request exception or HTTP error occurs, the program will exit.
    """
    try:
        response = requests.get(url, auth=HTTPBasicAuth(user,password),
            data="<rpc><show> <message-spool></message-spool></show></rpc>",verify=False
        )
        response.raise_for_status()
        logger.debug("Successfully queried server metrics: %s", response.status_code)
    except requests.exceptions.HTTPError as err:
        logger.error("HTTP error occurred: %s", err)
        raise SystemExit(err)
    except requests.exceptions.RequestException as err2:
        logger.error("Request exception occurred: %s", err2)
        raise SystemExit(err2)
    return response


def _get_next_page(solace_response: dict) -> str:
    """
    Extract the next page URI from the Solace API response.

    @param solace_response: The JSON response from the Solace API.
    @return: The 'nextPageUri' from the response, or an empty string if not found.
    """
    try:
        next_page = solace_response.get("meta", {}).get("paging", {}).get("nextPageUri", "")
        if next_page:
            logger.debug("Next page URI found: %s", next_page)
        else:
            logger.debug("No next page URI found in the response.")
    except KeyError as e:
        logger.error("KeyError: Missing expected key in the response: %s", e)
        next_page = ""
    return next_page
