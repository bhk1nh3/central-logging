"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

basic_url = "/api/v33/clusters/"
port = 7183

monitor_services = ["YARN", "hive", "HDFS", "impala", "hbase"]

logstash_host = "si0vmc3048.de.bosch.com"
logstash_port = 5053

clusters_info = [
    {"cluster": "AnP", "host": "an0vm003.de.bosch.com"},
    {"cluster": "RtP2", "host": "rt0vm772.de.bosch.com"},
    {"cluster": "SzP", "host": "sz0vm142.de.bosch.com"},
    {"cluster": "Si01", "host": "si0vm1862.de.bosch.com"},
    {"cluster": "Si02", "host": "si0vm2141.de.bosch.com"},
    {"cluster": "MdP", "host": "md0vm65.emea.bosch.com"},
    {"cluster": "MoP", "host": "mo0vm003.emea.bosch.com"},
    {"cluster": "HtvP", "host": "htvvm284.emea.bosch.com"},
    {"cluster": "Nh3P", "host": "nh3vm077.apac.bosch.com"},
    {"cluster": "JuP1", "host": "ju2avm003.us.bosch.com"},
    {"cluster": "CljP", "host": "cljvm088.emea.bosch.com"},
    {"cluster": "PgP1", "host": "pg0vm00061.apac.bosch.com"},
    {"cluster": "BrgP", "host": "brgvm00184.emea.bosch.com"},
    {"cluster": "SzhP1", "host": "szhvm093.apac.bosch.com"},
]
