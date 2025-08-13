import pandas as pd
import numpy as np
import datetime as dt
import ae_msd
from azure.devops.connection import Connection
from msrest.authentication import BasicAuthentication
from azure.devops.v7_1.work_item_tracking.models import Wiql
import logging
import warnings
import os
warnings.filterwarnings('ignore')

off_set_days = 1  # sun
period_days = 6  # mon

today = dt.date.today()
#today = dt.datetime(2024,10,14)
end = today - dt.timedelta(days=off_set_days)  # jan 8th - sun
start = end - dt.timedelta(days=period_days)  # jan 2nd - mon
end_str = end.strftime("%Y-%m-%d")
start_str = start.strftime("%Y-%m-%d")

start_minute = dt.datetime(start.year, start.month, start.day, 0, 0, 0)
end_minute = dt.datetime(end.year, end.month, end.day, 23, 59, 59)
start_minute_str = start_minute.strftime("%Y-%m-%dT%H:%M:%SZ")
end_minute_str = end_minute.strftime("%Y-%m-%dT%H:%M:%SZ")

#path = "/home/dte1nh3/KPI_scripts/"
path = os.getcwd() + '/'

logging.basicConfig(filename=path+"log.txt", level=logging.INFO, format="%(asctime)s %(message)s")
logging.info("started getting azure devops data")
logger = ae_msd.loggingConfigSupplier()

# this needs to be updated regularly
#personal_access_token = 'wl55gtsbm4ywwo5ikc3i72y4zaqsfbrdas7rjdgtbgiwmws7ol7q'
#organization_url = 'https://dev.azure.com/AE-MSD'

#credentials = BasicAuthentication('', personal_access_token)
#connection = Connection(base_url=organization_url, creds=credentials)
wit_client = ae_msd.make_connection(ae_msd.decrypt_password("PAT_USC")).clients.get_work_item_tracking_client()

query = "SELECT * FROM workitems WHERE [System.WorkItemType]='Incident' AND "
query += "[Custom.NatureofIncident] <> 'No Production' AND [System.State] NOT IN ('No Incident','Pending Production') AND "
query += "(([Custom.Starts] >= '"+start_str + \
    "'  AND [Custom.Starts] <= '"+end_str+"') AND "
query += "([Custom.End] <= '"+end_str+"'))"
query_wiql = Wiql(query=query)


# all data from azure devops that we need:
results = wit_client.query_by_wiql(query_wiql).work_items

# looping through each work item:
work_items = (wit_client.get_work_item(int(result.id)) for result in results)

data = []
my_list = []

for work_item in work_items:
    row = []
    row.append(work_item.id)
    row.append(work_item.fields["System.Title"])
    if ("Custom.Starts" in work_item.fields):
        row.append(work_item.fields["Custom.Starts"])
    else:
        row.append(start_minute_str)
    if ("Custom.End" in work_item.fields):
        row.append(work_item.fields["Custom.End"])
    else:
        row.append(end_minute_str)
    if ("Custom.IncidentOpen" in work_item.fields):
        row.append(work_item.fields["Custom.IncidentOpen"])
    else:
        row.append("NA")
    row.append(work_item.fields["Custom.Cluster2"])
    row.append(work_item.fields["Custom.Pipeline"])
    row.append(work_item.fields["Custom.PipelineType2"])
    data.append(row)

# one pandas dataframe with all the results
df = pd.DataFrame(data, columns=["ID", "Title", "Starts", "End","IncidentOpen", "Cluster2", "Pipeline", "PipelineType2"])
df = df.replace("SzhP", "SzhP1")  # official name of Suzhou plant ends with a 1


def getCorrectionTime(df):
    df['Correction_time_reference'] = 0
    for x in range(len(df["PipelineType2"])):
        if (df['PipelineType2'][x] != "MWS"):
            df =  df.copy()
            #df.loc[x, [Correction_time_reference]] = -2
            df['Correction_time_reference'][x] = -2
    return df


def getResponseTime(df):
    df['Response_time'] = 0.000
    for x in range(len(df["IncidentOpen"])):
        if (df['End'][x] != " "):
            # time_diff = (pd.DatetimeIndex(df["IncidentOpen"][x]) - pd.DatetimeIndex(df["Starts"][x]))/(dt.timedelta(hours=1))
            df['Response_time'][x] = df['time_diff'][x] + df['Correction_time_reference'][x]
            df['Response_time'][x] = float(df['Response_time'][x])
    return df


start_ts_list = [dt.datetime.strptime(
    x, "%Y-%m-%dT%H:%M:%SZ") for x in df["Starts"]]
df["Start_date"] = start_ts_list
df["start_dt"] = (df["Start_date"] + dt.timedelta(hours=2))
# df["start_dt"] = (df["Start_date"] + dt.timedelta(hours=2))
end_ts_list = [dt.datetime.strptime(
    x, "%Y-%m-%dT%H:%M:%SZ") for x in df["End"]]
df["End_date"] = end_ts_list


df["Starts-end"] = (pd.DatetimeIndex(df["End_date"]) -
                    pd.DatetimeIndex(df["Start_date"])) / (dt.timedelta(hours=1))
df["time_diff"] = (pd.DatetimeIndex(df["IncidentOpen"]) -
                   pd.DatetimeIndex(df["Starts"]))/(dt.timedelta(hours=1))


df = getCorrectionTime(df)
df = getResponseTime(df)
# final

# newdf = df[(df.origin == "JFK") & (df.carrier == "B6")]
df = df[df.Response_time > 4]

df = df.reindex(columns=["ID", "Title", "Starts", "End", "IncidentOpen",
                "Cluster2", "Pipeline", "PipelineType2", "Response_time"])
df.columns = ["Incident_ID", "Title", "Starts", "Ends", "Incident_Open",
              "Cluster", "Pipeline_Name", "Pipeline_Type", "Response_Time"]
if df.empty:
    noResponseData=[]
    noResponseData.append(["0","None",start_minute_str,"None","0","None","None","None","0"])
    df = pd.DataFrame(noResponseData,columns=["Incident_ID", "Title", "Starts", "Ends", "Incident_Open","Cluster", "Pipeline_Name", "Pipeline_Type", "Response_Time"],index=[1])
    

kw = end - dt.timedelta(days=period_days)
week = str(kw.isocalendar()[1])

df.to_csv(path+"data/msd_azure_incidents_response_time_isoweek_" +
          week+".csv", index=False)
