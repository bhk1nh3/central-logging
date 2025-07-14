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
    {"plant": "anp", "host": "an0vm00055.de.bosch.com", "name": "prodanpae"},
    {"plant" : "brgp", "host": "brgvm00253.emea.bosch.com", "name": "prodbrgpae"},
    {"plant": "cljp", "host": "cljvm00507.emea.bosch.com", "name": "prodcljpae"},
    {"plant": "htvp", "host": "htvvm00864.emea.bosch.com", "name": "prodhtvpae"},
    {"plant": "jup", "host": "ju2vm00367.us.bosch.com", "name": "prodjupae"},
    {"plant": "mdp", "host": "md0vm00200.emea.bosch.com", "name": "prodrbemae"},
    {"plant": "nh3p", "host": "nh3vm00028.apac.bosch.com", "name": "prodnhpae"},
    {"plant": "pgp", "host": "pg0vm00105.apac.bosch.com", "name": "prodpgpae"},
    {"plant": "rtp", "host": "rt0vm01391.de.bosch.com", "name": "prodrtpae"},
    {"plant": "szp", "host": "sz0vm00457.de.bosch.com", "name": "prodszpae"},
    {"plant": "szhp", "host": "szhvm00625.apac.bosch.com", "name": "prodszhpae"},
    {"plant": "wujp", "host": "wujvm00097.apac.bosch.com", "name": "prodwujpae"},
    {"plant": "ps", "host": "si0vm09780.de.bosch.com", "name": "kfkhwshared00"},
]
