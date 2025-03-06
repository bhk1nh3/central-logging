"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import os

# Elasticsearch Host details
ELASTICSEARCH_HOST="90e9dbd7867e4177b926393a8347f9e5.rb-ece.rbesz01.com"
ELASTICSEARCH_PORT=9243

# Elasticsearch Credentials
user = "YWVfcmJhcF9wX2NsdXN0ZXJhZG1pbg=="
password = "ZDQ0MWI5YjQ1MGZmYjIyMDdmZTFlODA5ZTJmOGM5ZDE="

# SSL/TLS Certificate Path
cert = os.path.join(os.path.dirname(os.path.dirname(__file__)), "docker_mount_folder/certs", "ca-bundle.crt")
cert_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), "docker_mount_folder/certs", "client.crt")
key_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), "docker_mount_folder/certs", "client.key")
ca_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), "docker_mount_folder/certs", "ca.crt")

# Headers and Params
header = { "Content-Type":"application/json","Accept":"application/json"}
param = (('v', ''),)

# Logstash Host details
logstash_host= "si0vmc3048.de.bosch.com"
logstash_port= 5049

# Elasticsearch URL
URL = 'https://{0}:{1}/'.format(ELASTICSEARCH_HOST, ELASTICSEARCH_PORT)

# Application Log Monitoring in a Single Index
# Format: { index-name : field name }
# Specify the field name in the index, such as the application name, to classify and calculate the log size
index_conf = {
    "cluster_health_index": "cluster"
}


