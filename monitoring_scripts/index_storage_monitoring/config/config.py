"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import os

# Elasticsearch Host details
ELASTICSEARCH_HOST = "<<ELASTICSEARCH_HOST>>"
ELASTICSEARCH_PORT = "<<ELASTICSEARCH_PORT>>"

# Elasticsearch Credentials
user = "<<ELASTICSEARCH_USER>>"
password = "<<ELASTICSEARCH_PAASWORD>>"

# SSL/TLS Certificate Path
cert = os.path.join(os.path.dirname(os.path.dirname(__file__)), "certs", "BOSCH-CA-DE_pem.cer")

# Headers and Params
header = {"Content-Type": "application/json", "Accept": "application/json"}
param = (('v', ''),)

# Logstash Host details
logstash_host = "<<LOGSTASH HOST>>"
logstash_port = "<<LOGSTASH PORT>>"

# Elasticsearch URL
URL = 'https://{0}:{1}/_cat/indices'.format(ELASTICSEARCH_HOST, ELASTICSEARCH_PORT)
