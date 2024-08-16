"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import json
import warnings
from threading import Thread

import requests

from config import plant_config as conf
from config.plant_config import *
from modules.create_session import ClouderaAPISession as cs
from modules.fetch_cluster_health import ClusterHealth

warnings.filterwarnings('ignore')


# path.append(".")

def senddata_to_logstash(records):
    url = 'http://{0}:{1}'.format(logstash_host, logstash_port)
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    try:
        response = requests.put(url, data=json.dumps(records), headers=headers)
        response.raise_for_status()
    except requests.exceptions.HTTPError as err:
        raise SystemExit(err)
    except requests.exceptions.RequestException as err2:
        raise SystemExit(err2)
    else:
        print("Successfully sent data to Logstash")


def main(cluster_info):
    session = cs(cluster_info['host'])
    cluster = ClusterHealth(session, cluster_info['cluster'])
    records = cluster.main_func()
    senddata_to_logstash(records)


if __name__ == "__main__":
    """
    Fetch the required informtaion for all the clusters
    Separate threads created for separate cluster
    """
    threads = []

    for cluster_detail in conf.clusters_info:
        process = Thread(target=main, args=[cluster_detail])
        process.start()
        threads.append(process)

    for process in threads:
        process.join()
