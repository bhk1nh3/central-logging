from sqlalchemy import create_engine
import logging
import datetime as dt
import pandas as pd
import ae_msd
import os
import sys

logger = ae_msd.loggingConfigSupplier()

try:
    table_name = 'kpi_data_completeness'

    #path = "/home/dte1nh3/KPI_scripts/"
    path = os.getcwd() + '/'
    logging.basicConfig(filename=path+"log_new.txt", level=logging.DEBUG, format="%(asctime)s %(message)s")
    logging.info("start consolidating files")

    # Get the latest incident_data file
    latest_file = max(
        (os.path.join(path, "data", f) for f in os.listdir(os.path.join(path, "data")) if
         f.startswith("kpi_data_completeness_")),
        key=os.path.getctime,
    )

    #latest_file = "/home/dte1nh3/KPI_scripts/data/kpi_data_completeness_2024-07-29.csv"

    # Check if the file has already been processed
    csv_file_name = os.path.basename(latest_file)
    log_file_path = path + "logs/input_file_logs.log"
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
