import os
from sys import platform, argv, path

if platform != "win32":
    path = str(os.path.abspath(os.getcwd())) +"/"
else:
    path = str(os.path.dirname(__file__)) + "\\"

ELASTICSEARCH_HOST="elastichost"
ELASTICSEARCH_PORT=9243
user = "dummyuser"
password = "dummypasswd="

cert = path+"BOSCH-CA-DE_pem.cer"
header = { "Content-Type":"application/json","Accept":"application/json"}
param = (('v', ''),)
logstash_host= "si0vmc3048.de.bosch.com"
logstash_port= 5049
URL = 'https://{0}:{1}/_cat/indices'.format(ELASTICSEARCH_HOST,ELASTICSEARCH_PORT)