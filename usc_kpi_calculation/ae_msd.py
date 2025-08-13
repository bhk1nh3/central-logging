import yaml
import logging
import logging.config
import logstash
import os
from logstash_async.handler import AsynchronousLogstashHandler
from msrest.authentication import BasicAuthentication
from azure.devops.connection import Connection
from credentials import password
from cryptography.fernet import Fernet
from sqlalchemy import create_engine

configFile = None;
organization_url = 'https://dev.azure.com/AE-MSD'

def loggingConfigSupplier():
    with open("logging.yml","rt") as loggingConfigFile:
        configFile = yaml.safe_load(loggingConfigFile.read())
        logging.config.dictConfig(configFile)
        loggerInstace=logging.getLogger('python-logstash-logger')
        loggerInstace.addHandler(AsynchronousLogstashHandler('10.139.93.40',5054,version=1,database_path=None))
    return loggerInstace

logger=loggingConfigSupplier()

# Generate a key and instantiate a Fernet instance
def generate_key():
    return Fernet.generate_key()

# Function for encrypting message using fernet key
def encrypt_password(password: str, key: bytes) -> bytes:
    fernet = Fernet(key)
    return fernet.encrypt(password.encode())

# Function for decryption of encrypted token
def decrypt_password(name) -> str:
    fernet_key = Fernet.generate_key()
    encrypted_token = encrypt_password(password(name), fernet_key)
    fernet = Fernet(fernet_key)
    return fernet.decrypt(encrypted_token).decode()

# Making connection to azure board using url and encrypted PAT
#def make_connection(PAT=decrypt_password('personal_access_token'),azure_url=organization_url):
def make_connection(PAT,azure_url=organization_url):
    credentials = BasicAuthentication('',PAT)
    connection = Connection(base_url=organization_url, creds=credentials)
    return connection

# Details for connecting to MY SQL
def mysql_connection(username='dte1nh3',host='SI0VM09350.de.bosch.com',password=decrypt_password('sql_database'),port='38220',database='DB_msd3_kpi_SQL'):    
    engine = create_engine(f'mysql+mysqlconnector://{username}:{password}@{host}:{port}/{database}')
    return engine

#Setting up Imapala ODBC values
def setImpalaOdbcValues():
    os.environ["ODBCINI"]="/opt/cloudera/impalaodbc/odbc.ini"
    os.environ["ODBCSYSINI"]="/opt/cloudera/impalaodbc"
