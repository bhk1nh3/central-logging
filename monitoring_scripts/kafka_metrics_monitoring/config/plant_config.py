"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import os
from config.logging_setup import setup_logging
logger = setup_logging()

cert_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), "docker_mount_folder/certs", "ca-bundle.crt")

kafka_port = 8587
#logstash_host = "si0vmc3822.de.bosch.com"
#logstash_port = 5051
logstash_host = "si0vmc3048.de.bosch.com"
logstash_port = 5070

HOSTNAMES = [
    {"plant": "sandbox", "host": "si0vm05628.de.bosch.com", "name": "kfkae041"},
    {"plant": "rtp", "host": "rt0vm01391.de.bosch.com", "name": "prodrtpae"},
    {"plant": "pgp", "host": "pg0vm00105.apac.bosch.com", "name": "prodpgpae"},
    {"plant": "clj", "host": "cljvm00507.emea.bosch.com", "name": "prodcljpae"},
    {"plant": "ps", "host": "si0vm09780.de.bosch.com", "name": "kfkhwshared00"},
    {"plant": "anp", "host": "an0vm00055.de.bosch.com", "name": "prodanpae"}
]
