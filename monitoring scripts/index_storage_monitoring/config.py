"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import os
from sys import platform

if platform != "win32":
    path = str(os.path.abspath(os.getcwd())) + "/"
else:
    path = str(os.path.dirname(__file__)) + "\\"

ELASTICSEARCH_HOST = "elastichost"
ELASTICSEARCH_PORT = 9243
user = "dummyuser"
password = "dummypasswd="

cert = path + "BOSCH-CA-DE_pem.cer"
header = {"Content-Type": "application/json", "Accept": "application/json"}
param = (('v', ''),)
logstash_host = "si0vmc3048.de.bosch.com"
logstash_port = 5049
URL = 'https://{0}:{1}/_cat/indices'.format(ELASTICSEARCH_HOST, ELASTICSEARCH_PORT)
