
"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

from config.logging_setup import setup_logging
logger = setup_logging()


def exclude_index(index: str) -> bool:
    """
    Exclude the indices if it is present in the below exclude list for monitoring.
    Logs the exclusion process.

    @param index: The name of the index to check.
    @return: False if the index should be excluded, True otherwise.
    """
    logger.debug(f"Checking if index '{index}' should be excluded.")
    exclude = [
        ".items-default-000001", ".management-beats", "triggered_watches",
        ".async-search", ".watches", "kibana", "watchers", "siem", "apm",
        "security", "lists-default", "fleet-enrollment", ".tasks",
        "fleet-policies", "observability", "transform-internal", "monitoring-logstash"
    ]
    for item in exclude:
        if item in index:
            logger.info(f"Excluding index '{index}' because it matches '{item}'.")
            return False
    logger.debug(f"Index '{index}' is not excluded.")
    return True


def delete_columns(item: dict) -> dict:
    """
    Removes specified unwanted fields from the given dictionary and returns the updated dictionary.

    @param item (dict): A dictionary representing an Elasticsearch record from which unwanted fields will be removed.
    @return dict: The updated dictionary with the specified fields removed.
    :param item:
    :param item:
    """
    delete_column = ['pri.store.size', 'pri', 'store.size', 'docs.deleted', 'docs.count']
    for column in delete_column:
        item.pop(column)
    logger.debug(f"Columns deleted from item: {item}")
    return item

