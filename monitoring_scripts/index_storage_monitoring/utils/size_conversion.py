
"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

from config.logging_setup import setup_logging
logger = setup_logging()


def convert_size_byte(index_size: str) -> int:
    """
    Convert a size string with units into bytes.
    This function parses a size string (e.g., '10kb', '5mb') and converts it to bytes.

    - @param index_size (str): The size string to convert.
    - @return int: The size in bytes.
    """
    units = {"kb": 1024, "mb": 1048576, "gb": 1073741824, "tb": 1099511627776, "b": 1}
    for unit in units:
        if unit in index_size:
            val = index_size.split(unit)[0]
            size_in_bytes = round(float(val) * units[unit])
            logger.debug(f"Converted {index_size} to {size_in_bytes} bytes")
            return size_in_bytes
    logger.debug(f"Returning {index_size} as bytes")
    return int(index_size)


def convert_size_mb(index_size: str) -> int:
    """
    Convert a size string with units into megabytes (MB).
    This function parses a size string (e.g., '10kb', '5mb') and converts it to megabytes.

    - @param index_size (str): The size string to convert.
    - @return int: The size in megabytes, rounded to three decimal places.
    """
    units = {"kb": 1 / 1024, "mb": 1, "gb": 1024, "tb": 1024 * 1024, "b": 1 / 1048576}
    for unit in units:
        if unit in index_size:
            val = index_size.split(unit)[0]
            size_in_mb = round(float(val) * units[unit], 3)
            logger.debug(f"Converted {index_size} to {size_in_mb} MB")
            return size_in_mb
    logger.debug(f"Returning {index_size} as MB")
    return int(index_size)

