"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import base64
import os
import platform

import yaml
from cryptography.fernet import Fernet


def get_filepath() -> str:
    """
    Returns the current directory path based on the operating system.
    @return: The current directory path, formatted with a trailing slash for Unix-like systems
             or a backslash for Windows.
    """
    if platform != "win32":
        path = str(os.path.abspath(os.getcwd())) + "/"
    else:
        path = str(os.path.dirname(__file__)) + "\\"
    return path


def get_technical_cred() -> (str, str):
    """
    Retrieves technical credentials from a YAML configuration file.

    The function reads the credentials from `credentials.yml`, decodes the base64-encoded user
    and password, and returns them as a tuple of UTF-8 encoded strings.

    Returns:
        tuple[str, str]: A tuple containing the user and password decoded from base64.

    @return: None
    """
    filepath = f"{get_filepath()}docker_mount_folder/credentials.yml"
    with open(filepath, 'r') as file:
        conf = yaml.safe_load(file)['credentials']
    cipher_suite = Fernet(conf['key'].encode())

    def decrypt(encoded_data: str) -> str:
        decoded_data = cipher_suite.decrypt(base64.urlsafe_b64decode(encoded_data.encode()))
        return decoded_data.decode('utf-8')

    user = decrypt(conf['user'])
    password = decrypt(conf['pass'])
    return user, password


def parse_response(response: dict) -> list:
    """
    Parses the JSON response to extract the 'items' field.
    The function assumes the response is a dictionary-like object with a JSON structure containing
    an 'items' field.

    @param response: The HTTP response object as a dictionary.
    @return: The list of items extracted from the JSON response.
    """
    json_obj = response.json()
    return json_obj['items']
