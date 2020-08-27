#!/usr/bin/bash
# Script to extract meta information from cloudera manager
curl -s "https://si0vm1862.de.bosch.com:7183/api/v7/clusters/aesi01dev/services/YARN/yarnApplications" \
--cacert "${LOGSTASH_BASE}/certificates/BOSCH-CA-DE_pem.cer" -u ${CM_USER}:${CM_PWD}