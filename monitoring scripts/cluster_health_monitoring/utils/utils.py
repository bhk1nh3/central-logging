import base64
import os
import platform

import yaml


def get_filepath():
    """
    Based on os it returns the current directory path
    @return: current directory path
    """
    if platform != "win32":
        path = str(os.path.abspath(os.getcwd())) + "/"
    else:
        path = str(os.path.dirname(__file__)) + "\\"
    return path


def get_technical_cred() -> (str, str):
    filepath = get_filepath() + "config" + "/credentials.yml"
    with open(filepath, 'r') as file:
        conf = yaml.safe_load(file)
    conf = conf['credentials']
    return str(base64.b64decode(conf['user']), "utf-8"), str(base64.b64decode(conf['password']), "utf-8")


def parse_response(response):
    json_obj = response.json()
    return json_obj['items']
