"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import logging


def setup_logging(level: int = logging.INFO) -> logging.Logger:
    """
    Configures and returns a logger for script-level logging.

    @param level: Logging level (e.g., logging.INFO, logging.DEBUG). Default is logging.INFO.
    @return: A configured logger instance that logs to the console.
    """
    logger = logging.getLogger(__name__)
    logger.setLevel(level)
    logger.propagate = False

    if logger.hasHandlers():
        logger.handlers.clear()

    console_handler = logging.StreamHandler()
    console_handler.setLevel(level)
    console_handler.setFormatter(
        logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
    )
    logger.addHandler(console_handler)

    return logger
