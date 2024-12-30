"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import os

# YARN API Info
basic_url = "/api/v33/clusters"
cloudera_port = 7183
headers = {"Content-Type": "application/json", "Accept": "application/json"}

# ES Info
elk_host = "https://90e9dbd7867e4177b926393a8347f9e5.rb-ece.rbesz01.com:9243"
elk_username = "elastic_user"
elk_password = "elastic_pass"

elk_cert = os.path.join(os.path.dirname(os.path.dirname(__file__)), "docker_mount_folder/certs", "ca-bundle.crt")

# Logstash Info
logstash_host = "si0vmc3048.de.bosch.com"
logstash_port = 5064

# Cluster Info
clusters_info = [
    {"cluster": "AnP", "host": "an0vm003.de.bosch.com", "cluster_name": "aeanpprod", "time_zone": "Europe/Paris"},
    {"cluster": "BrgP", "host": "brgvm00184.emea.bosch.com", "cluster_name": "aebrgpprod",
     "time_zone": "Europe/Lisbon"},
    {"cluster": "SzhP1", "host": "szhvm093.apac.bosch.com", "cluster_name": "aeszhp1prod",
     "time_zone": "Asia/Shanghai"},
    {"cluster": "RtP2", "host": "rt0vm772.de.bosch.com", "cluster_name": "aertp2prod", "time_zone": "Europe/Paris"},
    {"cluster": "SzP", "host": "sz0vm142.de.bosch.com", "cluster_name": "aeszpprod", "time_zone": "Europe/Paris"},
    {"cluster": "MdP", "host": "md0vm65.emea.bosch.com", "cluster_name": "aemdpprod", "time_zone": "Europe/Madrid"},
    {"cluster": "HtvP", "host": "htvvm284.emea.bosch.com", "cluster_name": "aehtvpprod",
     "time_zone": "Europe/Budapest"},
    {"cluster": "Nh3P", "host": "nh3vm077.apac.bosch.com", "cluster_name": "aenh3pprod", "time_zone": "Asia/Calcutta"},
    {"cluster": "JuP1", "host": "ju2avm003.us.bosch.com", "cluster_name": "aejup1prod", "time_zone": "America/Chicago"},
    {"cluster": "CljP", "host": "cljvm088.emea.bosch.com", "cluster_name": "aecljpprod",
     "time_zone": "Europe/Bucharest"},
    {"cluster": "PgP1", "host": "pg0vm00061.apac.bosch.com", "cluster_name": "aepgp1prod",
     "time_zone": "Asia/Kuala_Lumpur"}
]
