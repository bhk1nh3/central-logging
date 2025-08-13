import pyodbc
import pandas as pd
import datetime as dt
import logging
import sys
import time
import os
import warnings
import threading
import ae_msd
import requests

# Set up logging
ae_msd.setImpalaOdbcValues()
logger = ae_msd.loggingConfigSupplier()
warnings.filterwarnings('ignore')
logging.basicConfig(filename='kpi_data_completeness.log', level=logging.INFO)

# Webhook URL and path
webhook_url = 'https://bosch.webhook.office.com/webhookb2/cd2bdc0d-9d5c-4ae1-a50a-f3f161a72445@0ae51e19-07c8-4e4b-bb6d-648ee58410f4/IncomingWebhook/c0b73e59970c498f9fb2650317d5c717/c391aa9c-8e32-42db-8792-60d79ec5484b'
#path = "/home/dte1nh3/KPI_scripts/data"
path = os.getcwd() + '/data/'

# Plant connection information
plant_connection_list = {"AnP": "ANP", "BrgP": "BRGP", "CljP": "CLJP", "HtvP": "HTVP", "JuP1": "JUP1", "MdP": "MDP",
                         "MoP": "MOP", "Nh3P": "NH3P", "PgP1": "PGP1", "RtP2": "RTP2", "SzP": "SZP", "SzhP1": "SZHP1"}

# Lock and shared data
data_lock = threading.Lock()
latency_query_results = []

# Date calculation
today = dt.date.today()
#today = dt.datetime(2024,9,23)


days_until_last_monday = (today.weekday() - 0) % 7
last_monday = today - dt.timedelta(days=days_until_last_monday + 3)
start_date = last_monday - dt.timedelta(days=last_monday.weekday())
start_date_str = start_date.strftime('%Y-%m-%d')
end_date_str = (start_date + dt.timedelta(days=6)).strftime('%Y-%m-%d')

def execute_latency_query(connection, query):
    try:
        with connection.execute(query) as latency_query:
            print("Latency Query executed")
            time.sleep(240)
            return latency_query.fetchall()
    except Exception as e:
        handle_error(e)

def handle_error(exception):
    error_message = f"Error occurred:\n{str(exception)}"
    send_error_alert_to_teams(error_message)
    logging.exception(f"Error/Exception occurred: {type(exception).__name__} - {exception}")
    print("Error occurred:", str(exception))

def send_error_alert_to_teams(error_message):
    headers = {'Content-Type': 'application/json'}
    payload = {"text": f"Error Alert: {error_message}"}

    try:
        response = requests.post(webhook_url, json=payload, headers=headers)
        if response.status_code == 200:
            print("Error alert sent successfully to Teams.")
        else:
            print(f"Failed to send error alert. Status code: {response.status_code}")
    except Exception as e:
        print(f"An error occurred while sending error alert: {str(e)}")

def process_database(connection, db, plant):
    mws_data_completeness_table = pd.read_sql(f"SHOW TABLES IN {db} LIKE 'mws_data_completeness_reporting'", connection)

    if len(mws_data_completeness_table) > 0:
        query1, query2 = "SET mem_limit = 4g", f"""
            SELECT
                '{start_date_str}' AS start_date,
                '{end_date_str}' AS end_date,
                COALESCE(SUM(invalid_records_per_day), 0) AS invalid_xml,
                COALESCE(SUM(count_of_missing_testid), 0) AS missing_testid,
                COALESCE(SUM(tests_per_day_from_adapters), 0) AS tests_from_adapters
            FROM {db}.mws_data_completeness_e2e
            WHERE process_date BETWEEN '{start_date_str}' AND '{end_date_str}'
        """
        print("DSN:", plant_connection_list[plant])
        print("Query:", query2)

        latency_query_result = execute_latency_query(connection, query2)
        if latency_query_result:
            result_list = latency_query_result[0][2:]
            with data_lock:
                latency_query_results.append(["MWS-xml", plant, start_date, end_date_str, *result_list])
            return True
    else:
        print("Table does not exist: mws_data_completeness_reporting")
        return False

def process_plant_data(plant, dsn_name):
    try:
        connection = pyodbc.connect(f"DSN={dsn_name}", autocommit=True, timeout=600)
        if sys.platform != "win32":
            connection.setencoding("utf-8")

        all_dbs = pd.read_sql("SHOW DATABASES", connection)["name"].tolist()

        for db in all_dbs:
            if "user_" not in db and "test" not in db and db == "share_rbap_monitoring":
                print("Processing plant:", plant, "Database:", db)
                if process_database(connection, db, plant):
                    print("Processing completed for Database:", db)
    except Exception as e:
        handle_error(e)
    finally:
        locals().get('connection', None) and connection.close()
        logging.info(f"{plant} done")
        print(f"{plant} done")

# Create and start a thread for each plant's data processing
threads = [threading.Thread(target=process_plant_data, args=(plant, dsn_name)) for plant, dsn_name in plant_connection_list.items()]

# Wait for all threads to finish
[thread.start() for thread in threads]
[thread.join() for thread in threads]

# Process the latency_query_results and save them to a CSV file
csv_file_path = os.path.join(path, f"kpi_data_completeness_{start_date_str}.csv")

# Save the DataFrame to the CSV file
columns = ["system", "plant", "start_date", "end_date", "invalid_records", "missing_testid", "tests_from_adapters"]
kpi_data_completeness_df = pd.DataFrame(latency_query_results, columns=columns)
kpi_data_completeness_df.to_csv(csv_file_path, index=False)

print("Data saved to CSV file:", csv_file_path)

