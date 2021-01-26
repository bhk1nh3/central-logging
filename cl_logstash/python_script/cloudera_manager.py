""" This script is called by Logstash frequently to extract meta information about
the status of yarn processes from cloudera manager
"""

# standard python libraries
from contextlib import contextmanager
import json
import os

# official python libraries
import requests
from requests.auth import HTTPBasicAuth
import elasticapm  # pylint: disable=F0401


os.environ["ELASTIC_APM_SERVICE_NAME"] = "cloudera_manager"
USER = os.environ["TECH_USER"]
PWD = os.environ["TECH_PWD"]
PORT = os.environ["CM_PORT"]
HOST = os.environ["CM_HOST"]


def get_applications() -> None:
    """ Print yarn applications to stdout"""
    yarn_applications = requests.get(
        f"{HOST}:{PORT}/api/v7/clusters/aesi01dev/services/YARN/yarnApplications",
        auth=HTTPBasicAuth(USER, PWD),
        verify=f"{os.environ['LOGSTASH_BASE']}/certificates/BOSCH-CA-DE_pem.cer",
    ).json()
    print(json.dumps(yarn_applications))


def main() -> None:
    """ Main function. Instantiates apm agent and calls functionality """
    with setup_apm_agent():
        get_applications()


@contextmanager
def setup_apm_agent() -> None:
    """ Setup  apm agent named after script file"""
    client = elasticapm.Client()
    elasticapm.instrument()
    client.begin_transaction("main")
    try:
        yield
    finally:
        client.end_transaction("main")


if __name__ == "__main__":
    main()
