"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import logging
import os
from logging.handlers import RotatingFileHandler

# Directory to store log files
LOG_DIR = 'log'
if not os.path.exists(LOG_DIR):
    os.makedirs(LOG_DIR)


def get_log_filename() -> str:
    """
    Return the path to the fixed log filename.
    @return: Path to the log file.
    """
    return os.path.join(LOG_DIR, 'app_logs.log')


def setup_logging(console_output: bool = True) -> logging.Logger:
    """
    Set up logging configuration with size-based rotation and return the logger.
    Configures:
        - RotatingFileHandler: For size-based log rotation.
        - Optional StreamHandler: For console output, controlled by the `console_output` parameter.

    @param console_output: bool - If True, logs will be printed to the console. Default is True.
    @return: Logging.Logger - Configured logger instance.
    """

    logger = logging.getLogger()
    logger.setLevel(logging.DEBUG)

    if logger.hasHandlers():
        logger.handlers.clear()

    # File handler for log rotation
    handler = RotatingFileHandler(
        get_log_filename(),
        maxBytes=5 * 1024 * 1024,  # 5 MB file size limit
        backupCount=3,  # Keep the last 3 log files
        encoding='utf-8'
    )
    handler.setFormatter(logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s'))
    logger.addHandler(handler)

    # Optional console handler
    if console_output:
        console_handler = logging.StreamHandler()
        console_handler.setFormatter(logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s'))
        logger.addHandler(console_handler)

    return logger

