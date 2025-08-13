"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import base64
import config.pstore as pstore
from config.logging_setup import setup_logging

logger = setup_logging(console_output=False)


def search_for_key(key, dictionary):
    """
    Search for a key in a nested dictionary.

    @param key: The key to search for.
    @param dictionary: The dictionary to search within.
    @return: The value associated with the key, or 0 if not found.
    """
    logger.debug("Searching for key '%s' in dictionary.", key)
    for current_key, value in dictionary.items():
        if current_key == key:
            logger.info("Key '%s' found with value: %s", key, value)
            return value
        elif isinstance(value, dict):
            logger.debug("Descending into nested dictionary for key '%s'.", key)
            result = search_for_key(key, value)
            if result:
                return result
    logger.warning("Key '%s' not found. Returning 0.", key)
    return 0


class SolacePass:
    """
    Handle encoding of user credentials for Solace connections.
    """

    def __init__(self):
        """
        Encode and store the technical user credential.
        """
        try:
            self.user = base64.b64encode(bytes(pstore.techUser, 'utf-8'))
            logger.info("User credential encoded successfully.")
        except AttributeError as e:
            logger.error("Failed to encode technical user credential: %s", e)
            raise

    def get_pwd(self, plant):
        """
        Get the encoded password for a specific plant.

        @param plant: The plant identifier.
        @return: The base64-encoded password for the plant.
        """
        try:
            keyPass = base64.b64encode(bytes(pstore.pwd[plant], 'utf-8'))
            logger.info("Password for plant '%s' encoded successfully.", plant)
            return keyPass
        except KeyError:
            logger.error("Password not found for plant: %s", plant)
            raise KeyError(f"Password not found for plant {plant}")
        except Exception as e:
            logger.error("Failed to encode password for plant '%s': %s", plant, e)
            raise
