"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

from threading import Thread

from modules.tableau_monitor import TableauViewMonitor
from utils.utils import get_yaml_config

if __name__ == "__main__":
    """
    Main file to initiate the Tableau_View_Monitor for all clusters.
    This script fetches all the cluster information and initiates the 
    monitoring class for each cluster using multithreading.
    """
    clusters_info = get_yaml_config()
    threads = []
    for cluster_detail in clusters_info:
        if not cluster_detail.get('test_cluster', False):
            tableau_monitor = TableauViewMonitor(cluster_detail)
            process = Thread(target=tableau_monitor._main_function)
            process.start()
            threads.append(process)

    for process in threads:
        process.join()
