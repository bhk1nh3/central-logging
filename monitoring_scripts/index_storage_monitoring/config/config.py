"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import os
from docker_mount_folder.elasticserach_cred import *

# SSL/TLS Certificate Path
cert = os.path.join(os.path.dirname(os.path.dirname(__file__)), "docker_mount_folder/certs", "ca-bundle.crt")

# Headers and Params
header = {"Content-Type": "application/json", "Accept": "application/json"}
param = (('v', ''),)

# Logstash information
logstash_host = "si0vmc3048.de.bosch.com"
logstash_port = 5049


# Elasticsearch URL
URL = f'{elastic_search}/_cat/indices'


# Application Log Monitoring in a Single Index
# Format: { index-name : field name }
# Specify the field name in the index, such as the application name, to classify and calculate the log size
index_conf = {
    "cluster_health_index": "cluster"
}

