"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import argparse

from config.plant_config import *
from modules.cookie_manager import CookieManager
from modules.metrics_fetcher import MetricsFetcher


def get_cli_arguments() -> dict:
    """
    Extract arguments passed to function during CLI call.
    This function parses command-line arguments and returns them as a dictionary.
    @return: A dictionary containing the parsed CLI arguments.
    """
    logger.info("Parsing command-line arguments.")
    cli_parser = argparse.ArgumentParser(description="Fetch metrics for a specified plant.")
    cli_parser.add_argument("--plant", dest="plant", required=True, help="The plant name for fetching data.")
    args = vars(cli_parser.parse_args())
    logger.info(f"Parsed arguments: {args}")
    return args


if __name__ == "__main__":
    cli_arguments = get_cli_arguments()
    logger.info(f"Searching for host with plant {cli_arguments['plant']}.")
    host = next((host for host in HOSTNAMES if host['plant'] == cli_arguments['plant']), None)

    if host:
        logger.info(f"Host found for plant {cli_arguments['plant']}: {host}")
        cookie_manager = CookieManager()
        fetcher = MetricsFetcher(host, cookie_manager)

        logger.info("Processing metrics...")
        fetcher.process_metrics()
        logger.info("Metrics processing complete.")
    else:
        logger.error(f"No hostname found for plant {cli_arguments['plant']}. Please check the plant name.")
