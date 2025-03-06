
""""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

from config.logging_setup import setup_logging
from modules.elk_monitor import ELKMonitor

logger = setup_logging()

if __name__ == "__main__":
    """
     Main Function:
     1. Initialize the ELKMonitor instance.
     """
    try:
        logger.info("Initializing ELKMonitor instance.")
        elk_monitor = ELKMonitor()
        elk_monitor._fetch_indices_info()
    except Exception as e:
        logger.exception("An error occurred during the execution of the ELK monitoring process.")

