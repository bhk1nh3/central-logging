 """
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import argparse
from modules.solace_interface import *


def get_cli_arguments() -> dict:
    """
    Extract command-line arguments passed to the script and return as a dictionary.

    This function uses argparse to handle required parameters for CLI interaction,
    including 'metric', 'plant', and 'vpn'.

    @return: A dictionary containing the parsed arguments.
    """
    logger.debug("Parsing command-line arguments.")
    cli_parser = argparse.ArgumentParser(description="Solace Metrics Collector")
    cli_parser.add_argument("--metric", dest="metric", required=True,
                            help="Specify the metric type: 'server' or 'endpoints'")
    cli_parser.add_argument("--plant", dest="plant", required=True, help="Plant identifier for Solace instance.")
    cli_parser.add_argument("--vpn", dest="vpn", required=True, help="VPN identifier for Solace instance.")
    args = cli_parser.parse_args()
    logger.info("CLI arguments parsed successfully.")
    return vars(args)


def collect_solace_metrics() -> None:
    """
    Collect Solace metrics based on the provided CLI arguments and print them to stdout in JSON format.

    This function first parses the CLI arguments and then collects either server metrics or endpoint
    metrics from the Solace instance, based on the 'metric' argument. It raises an error if an invalid
    metric type is provided.

    @raises ValueError: If the 'metric' argument is neither 'server' nor 'endpoints'.
    @return: None
    """
    logger.info("Starting Solace metrics collection.")

    try:
        cli_arguments = get_cli_arguments()
        solace = SolaceInterface(cli_arguments["plant"], cli_arguments["vpn"])
        logger.debug(
            f"Initialized SolaceInterface with plant: {cli_arguments['plant']} and vpn: {cli_arguments['vpn']}")

        if cli_arguments["metric"] == "server":
            print(solace.get_server_metrics())
        elif cli_arguments["metric"] == "endpoints":
            print(solace.get_endpoint_metrics())

    except Exception as e:
        logger.error(f"An error occurred while collecting Solace metrics: {str(e)}")
        raise


if __name__ == "__main__":
    try:
        collect_solace_metrics()
    except Exception as e:
        logger.error(f"Script execution failed: {str(e)}")
