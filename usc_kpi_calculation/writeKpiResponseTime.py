from sqlalchemy import create_engine
from sqlalchemy.sql import text
from sqlalchemy.orm import sessionmaker
import logging
import datetime as dt
import pandas as pd
import ae_msd
import os
import sys

logger =  ae_msd.loggingConfigSupplier()

try:
    table_name = 'msd_azure_incidents_response_time'

    #path = "/home/dte1nh3/KPI_scripts/"
    path = os.getcwd() + '/'
    logging.basicConfig(filename=path+"log_new.txt", level=logging.DEBUG, format="%(asctime)s %(message)s")
    logging.info("start consolidating files")

    # Get the latest incident_data file
    latest_file = max(
        (os.path.join(path, "data", f) for f in os.listdir(os.path.join(path, "data")) if
         f.startswith("msd_azure_incidents_response_time_isoweek_")),
        key=os.path.getctime,
    )

    #latest_file = "/docker_files/data/msd_azure_incidents_response_time_isoweek_39.csv"

    # Check if the file has already been processed
    csv_file_name = os.path.basename(latest_file)
    log_file_path = path + "logs/msd_azure_incidents_response_time.log"
    if os.path.exists(log_file_path):
        with open(log_file_path, 'r') as log_file:
            if csv_file_name in log_file.read():
                print("File already processed.")
                sys.exit()

    try:
        incidents_df = pd.read_csv(latest_file)
        # Write the DataFrame to the MySQL table
        incidents_df.to_sql(name=table_name, con=ae_msd.mysql_connection(), if_exists='append', index=False)
        print(f"Data has been successfully written to {table_name} table.")
    except Exception as exception:
        print(f"pyodbc connection {exception}")

except Exception as exception:
     logger.exception("Error/Exception obatined while saving the data into table : " + f" is : {type(exception).__name__}" + f" of cause {exception}")
     print("Error/Exception obatined while saving the data into table : " + f" is : {type(exception).__name__}" + f" of cause {exception}")
