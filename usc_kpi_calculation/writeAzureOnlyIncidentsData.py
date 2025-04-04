from sqlalchemy import create_engine
from sqlalchemy.sql import text
from sqlalchemy.orm import sessionmaker
import logging
import datetime as dt
import pandas as pd
import ae_msd
import os
logger =  ae_msd.loggingConfigSupplier()

prev_year = str((dt.date.today() - dt.timedelta(days=7)).year)
prev_month = str((dt.date.today() - dt.timedelta(days=7)).month)
prev_date = str((dt.date.today() - dt.timedelta(days=7)).day)
prev_week_date = prev_year + prev_month + prev_date

year = str(dt.date.today().year)
month = str(dt.date.today().month)
date = str(dt.date.today().day)
prev_week = str(dt.date.today().day)
date_of_run = year + month + date
#date_of_run = "2024107"
#
try:
    table_name = 'msd_all_azure_incidents'

    #path = "/home/dte1nh3/KPI_scripts/"
    path = os.getcwd() + '/'
    logging.basicConfig(filename=path+"log_new.txt", level=logging.DEBUG, format="%(asctime)s %(message)s")
    logging.info("start consolidating files")

    def truncate_table():
        try:
            Session = sessionmaker(bind=ae_msd.mysql_connection())
            session = Session()
            query = text(f"TRUNCATE TABLE {table_name}")
            result = session.execute(query)
            session.close()
            print("table truncated")
        except Exception as exception:
            log = logger.exception("Error/exception while truncating: " +
                                   table_name + f" is : {type(exception).__name__}" + f" of cause {exception}")
            print(
                "Error/exception while truncating: " + table_name + f" is : {type(exception).__name__}" + f" of cause {exception}")

    try:
        truncate_table()
        incidents_df = pd.read_csv(path + "data/azure_incidents_data_" + date_of_run + ".csv")
        # Write the DataFrame to the MySQL table
        incidents_df.to_sql(name=table_name, con=ae_msd.mysql_connection(), if_exists='append', index=False)
        print(f"Data has been successfully written to {table_name} table.")
    except Exception as exception:
        print(f"pyodbc connection {exception}")

except Exception as exception:
     logger.exception("Error/Exception obatined while saving the data into table : " + f" is : {type(exception).__name__}" + f" of cause {exception}")
     print("Error/Exception obatined while saving the data into table : " + f" is : {type(exception).__name__}" + f" of cause {exception}")
