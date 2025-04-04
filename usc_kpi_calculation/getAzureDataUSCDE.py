import datetime as dt
import logging
from azure.devops.connection import Connection
from msrest.authentication import BasicAuthentication
from azure.devops.v7_1.work_item_tracking.models import Wiql
import pandas as pd
import numpy as np
import ae_msd
import json
import os
from bs4 import BeautifulSoup

import warnings
warnings.filterwarnings('ignore')

off_set_days = 1
logger_instance = ae_msd.logger

today = dt.date.today()
#today = dt.datetime(2024,10,28)
end = today - dt.timedelta(days=off_set_days)
start = dt.date(2022,1,1)
end_str = end.strftime("%Y-%m-%d")
start_str = start.strftime("%Y-%m-%d")

start_minute = dt.datetime(start.year, start.month, start.day, 0, 0, 0)
end_minute = dt.datetime(end.year, end.month, end.day, 23, 59, 59)
start_minute_str = start_minute.strftime("%Y-%m-%dT%H:%M:%SZ")
end_minute_str = end_minute.strftime("%Y-%m-%dT%H:%M:%SZ")

#path = "/home/dte1nh3/KPI_scripts/"
path = os.getcwd() + '/'


#personal_access_token = 'wl55gtsbm4ywwo5ikc3i72y4zaqsfbrdas7rjdgtbgiwmws7ol7q'
organization_url = 'https://dev.azure.com/AE-MSD'

#credentials = BasicAuthentication('', personal_access_token)
#connection = Connection(base_url=organization_url, creds=credentials)
wit_client = ae_msd.make_connection(ae_msd.decrypt_password('PAT_USC')).clients.get_work_item_tracking_client()

query = "SELECT * FROM workitems WHERE "
query += " [System.State] != 'No Incident' AND "
query += "([System.CreatedDate] >= '"+start_str+"'  AND [System.CreatedDate] <= '"+end_str+"')"
#query += "([Custom.End] >= '"+start_str+"' AND [Custom.End] <= '"+end_str+"'))"
query_wiql = Wiql(query=query)


#all data from azure devops that we need:
results = wit_client.query_by_wiql(query_wiql).work_items

#looping through each work item:
work_items = (wit_client.get_work_item(int(result.id)) for result in results)

data = []
my_list = []

for work_item in work_items:
    row = []
    row.append(work_item.id)
    row.append(work_item.fields["System.WorkItemType"])
    row.append(work_item.fields["System.Title"])
    row.append(work_item.fields["System.State"])
    if("Custom.Starts" in work_item.fields):
        row.append(work_item.fields["Custom.Starts"])
    elif("System.CreatedDate" in work_item.fields):
        row.append(work_item.fields["System.CreatedDate"])
    else:
        row.append("NA")
    if("Custom.End" in work_item.fields):
        row.append(work_item.fields["Custom.End"])
    elif("Microsoft.VSTS.Common.ClosedDate" in work_item.fields):
        row.append(work_item.fields["Microsoft.VSTS.Common.ClosedDate"])
    else:
        row.append("NA")
    if("Custom.Pipeline" in work_item.fields):
        row.append(work_item.fields["Custom.Pipeline"])
    else:
        row.append("NA")
    if("Custom.Cluster2" in work_item.fields):
        row.append(work_item.fields["Custom.Cluster2"])
    else:
        row.append("NA")
    if("Custom.PipelineType2" in work_item.fields):
        row.append(work_item.fields["Custom.PipelineType2"])
    elif("Custom.Pipeline" in work_item.fields):
        row.append(work_item.fields["Custom.Pipeline"])
    else:
        row.append("NA")
    if("Custom.PriorityLevel" in work_item.fields):
        row.append(work_item.fields["Custom.PriorityLevel"])
    else:
        row.append("NA")
    if("Custom.DetectionSource" in work_item.fields):
        row.append(work_item.fields["Custom.DetectionSource"])
    else:
        row.append("NA")
    if("Custom.ResponsibleTeam" in work_item.fields):
        row.append(work_item.fields["Custom.ResponsibleTeam"])
    else:
        row.append("NA")
    if("Custom.NatureofIncident" in work_item.fields):
        row.append(work_item.fields["Custom.NatureofIncident"])
    elif("Custom.ServiceRequestType" in work_item.fields):
        row.append(work_item.fields["Custom.ServiceRequestType"])
    else:
        row.append("NA")
    if("Custom.IncidentOpen" in work_item.fields):
        row.append(work_item.fields["Custom.IncidentOpen"])
    elif("System.CreatedDate" in work_item.fields):
        row.append(work_item.fields["System.CreatedDate"])
    else:
        row.append("NA")
    if("Custom.Datarecovered" in work_item.fields):
        row.append(work_item.fields["Custom.Datarecovered"])
    else:
        row.append("NA")
    if("Custom.DataLost" in work_item.fields):
        row.append(work_item.fields["Custom.DataLost"])
    else:
        row.append("NA")
    if("Custom.StopDataFlow" in work_item.fields):
        row.append(work_item.fields["Custom.StopDataFlow"])
    else:
        row.append("NA")
    if("Microsoft.VSTS.Common.ResolvedDate" in work_item.fields):
        row.append(work_item.fields["Microsoft.VSTS.Common.ResolvedDate"])
    else:
        row.append("NA")
    if("System.AssignedTo" in work_item.fields):
        assignedto_field = work_item.fields["System.AssignedTo"]
        displayNames  = assignedto_field['displayName']
        row.append(displayNames)
    else:
        row.append("NA")
    if("Custom.IRPapplied" in work_item.fields):
        row.append(work_item.fields["Custom.IRPapplied"])
    else:
        row.append("NA")
    if("Custom.Routingrequired" in work_item.fields):
        row.append(work_item.fields["Custom.Routingrequired"])
    else:
        row.append("NA")
    if("Custom.Ticketnumber" in work_item.fields):
        row.append(work_item.fields["Custom.Ticketnumber"])
    else:
        row.append("NA")
    if("System.Description" in work_item.fields):
        soup = BeautifulSoup(work_item.fields["System.Description"], "html.parser")
        for data in soup(['style', 'script']):
            data.decompose()
        text=' '.join(soup.stripped_strings)
        row.append(text)
    else:
        row.append("NA")
   # if("System.RCA" in work_item.fields):
    #    soup = BeautifulSoup(work_item.fields["System.RCA"], "html.parser")
     #   for data in soup(['style', 'script']):
      #      data.decompose()
       # text=' '.join(soup.stripped_strings)
       # row.append(text)
   # else:
    #    row.append("NA")
    #if("System.NatureofResolution" in work_item.fields):
     #   soup = BeautifulSoup(work_item.fields["System.NatureofResolution"], "html.parser")
      #  for data in soup(['style', 'script']):
       #     data.decompose()
        #text=' '.join(soup.stripped_strings)
       # row.append(text)
   # else:
    #    row.append("NA")



    data.append(row)

def getCorrectionTime(df):
        df['Correction_time_reference'] = 0
        for x in range(len(df["PipelineType2"])):
            if( df['PipelineType2'][x] != "MWS"):
               df = df.copy()
               #df.loc[x, [Correction_time_reference]] = -2
               df['Correction_time_reference'][x] = -2
        return df


def getResponseTime(df):
        df['Time_to_detect'] = 0.000
        for x in range(len(df["IncidentOpen"])):
                if( df['End'][x] != " "):
                    #time_diff = (pd.DatetimeIndex(df["IncidentOpen"][x]) - pd.DatetimeIndex(df["Starts"][x]))/(dt.timedelta(hours=1))
                    df['Time_to_detect'][x] = df['time_diff'][x] + df['Correction_time_reference'][x]
                    df['Time_to_detect'][x] = float(df['Time_to_detect'][x])

        return df


def getUnavailability(df):
        df['unavailability_time'] = 0.000
        for x in range(len(df['StopDataFlow'])):
            df['unavailability_time'][x] = df['Starts-end'][x]

        return df

def getResolutionTime(df):
        df['Time_to_solve'] = 0.000
        time_diff = 0.000
        for x in range(len(df['IncidentOpen'])):
            time_diff = (df['unavailability_time'][x] - df['Time_to_detect'][x])
            if( time_diff > 0):
                df['Time_to_solve'][x] = time_diff
        return df

def getTimeFormat(df):
    df['IncidentOpen_date'] = ""
    df['incident_dt'] = None
    incident_ts_list = ""
    for x in range(len(df['IncidentOpen'])):
        try:
            incident_ts_list = dt.datetime.strptime(df['IncidentOpen'][x], "%Y-%m-%dT%H:%M:%S.%fZ")
        except:
            incident_ts_list = dt.datetime.strptime(df['IncidentOpen'][x], "%Y-%m-%dT%H:%M:%SZ")
        df['IncidentOpen_date'][x] = incident_ts_list
        df["incident_dt"][x] = (df["IncidentOpen_date"][x] + dt.timedelta(hours=2))
    df['IncidentOpens'] = pd.to_datetime(df['incident_dt']).dt.strftime('%Y/%m/%d %I:%M:%S %p')
    return df

#one pandas dataframe with all the results
df = pd.DataFrame(data, columns=["ID","WorkItemType", "Title", "State", "Starts", "End", "Pipeline", "Cluster2",  "PipelineType2", "PriorityLevel", "DetectionSource",  "ResponsibleTeam", "NatureofIncident", "IncidentOpen", "Datarecovered", "DataLost", "StopDataFlow", "ResolvedDate", "AssignedTo", "IRPapplied", "Routingrequired", "Ticketnumber","Description"])
df = df.replace("SzhP", "SzhP1") #official name of Suzhou plant ends with a 1
df = df.replace("NA", " ") #make the NA  to null values

# to get date format
import datetime as dt

def parse_datetime(datetime_str):
    if datetime_str.strip():  # Check if the string is not empty or whitespace only
        try:
            return dt.datetime.strptime(datetime_str, "%Y-%m-%dT%H:%M:%S.%fZ")
        except ValueError:
            try:
                return dt.datetime.strptime(datetime_str, "%Y-%m-%dT%H:%M:%SZ")
            except ValueError:
                # Handle the case where the string does not match any of the expected formats
                return(" ")
    return None  # Return None if the string is empty or whitespace

start_ts_list = [parse_datetime(x) for x in df["Starts"]]

df["Start_date"] = start_ts_list
df["start_dt"] = (df["Start_date"] + dt.timedelta(hours=2))

#to replace " " in End column to some value.
ends = dt.date(2000,1,1)
end_str = ends.strftime("%Y-%m-%d")
end_str_min= dt.datetime(ends.year, ends.month, ends.day, 0, 0, 0)
end_minute_str = end_str_min.strftime("%Y-%m-%dT%H:%M:%SZ")

df["End_date"] = np.where(df["End"] == " ", end_minute_str, df["End"])
end_ts_list = [parse_datetime(x) for x in df["End_date"]]
df["End_date"] = end_ts_list


#calculate time difference in hours
df["Starts-end"] = (pd.DatetimeIndex(df["End_date"]) - pd.DatetimeIndex(df["Start_date"])) /(dt.timedelta(hours=1))

df["Starts-end"] = np.where(df["Starts-end"] < 0, 0.000, df["Starts-end"])

df["time_diff"] = (pd.DatetimeIndex(df["IncidentOpen"]) - pd.DatetimeIndex(df["Starts"]))/(dt.timedelta(hours=1))

df = getCorrectionTime(df)
df = getResponseTime(df)
df = getUnavailability(df)
df = getResolutionTime(df)

df = df.round(2)
#get year, month and week
df['date'] = pd.to_datetime(df['start_dt'], format = '%Y-%m-%d' )
df['K_year'] = pd.DatetimeIndex(df["date"]).year
df['K_month'] = pd.DatetimeIndex(df["date"]).month
df['K_weeks'] = pd.to_datetime(df["date"]).dt.isocalendar().week

# Convert 'StopDataFlow' column to numeric (handling errors)
df['StopDataFlow'] = pd.to_numeric(df['StopDataFlow'], errors='coerce')

# Convert numeric values to integers (NaN values will remain as NaN)
df['StopDataFlow'] = df['StopDataFlow'].astype('Int64')

# Convert 'Routingrequired' column to numeric (handling errors)
df['Routingrequired'] = pd.to_numeric(df['Routingrequired'], errors='coerce')

# Convert numeric values to integers (NaN values will remain as NaN)
df['Routingrequired'] = df['Routingrequired'].astype('Int64')

#df['Routingrequired'] = df['Routingrequired'].astype(int)
df['Starts-end'] =  np.where(df["Starts-end"] <= 0.00, "", df["Starts-end"])
df['Time_to_detect'] = np.where(df["Time_to_detect"] <= 0.00, "", df["Time_to_detect"])
df['unavailability_time'] = np.where(df["unavailability_time"] <= 0.00, "", df["unavailability_time"])
df['Time_to_solve'] = np.where(df['Time_to_solve'] <= 0.00, "", df['Time_to_solve'])
df['ResponsibleTeam'] = np.where(df['ResponsibleTeam'] == " ", "USC" ,df['ResponsibleTeam'])
url_str = 'https://dev.azure.com/AE-MSD/USC/_workitems/edit/'
url_list = [url_str + str(x) for x in df["ID"]]
df["Incident_URL"] = url_list
df['Title'] = df['Title'].str.replace("'","")

df['Starts'] = df['start_dt']
df['End'] = df['End_date']


#to get populate the file name
year = str(today.year)
month = str(today.month)
date = str(today.day)
date_of_run = year + month + date

df["Data_generated_On"] = date_of_run

df = df.reindex(columns = ["K_year", "K_month", "K_weeks","WorkItemType","ID", "Title", "Cluster2", "Starts", "End", "Pipeline", "PipelineType2", "NatureofIncident", "PriorityLevel", "AssignedTo", "ResponsibleTeam", "Incident_URL", "Ticketnumber","Description", "IRPapplied", "Routingrequired", "IncidentOpen", 'ResolvedDate', "State", "StopDataFlow", "unavailability_time", "Starts-end", "Time_to_detect", "Correction_time_reference", "Time_to_solve", "DetectionSource", "DataLost",  "Datarecovered", "Data_generated_On"])

df.columns = ['Year', 'Month', 'KW','Work_Item_Type', 'Incident_Id', 'Title', 'cluster', 'Starts', 'Ends', 'Data_Pipeline', 'Type_of_Data_Pipeline', 'Nature_of_Incident', 'Priority_Level', 'Assigned_To', 'Responsible_Team', 'Incident_URL', 'Ticket_Number','Description','IRP_applied', 'Routing_Required', 'Ticket_Created', 'Ticket_Resolved','State', 'Stop_Data_Flow', 'Time_of_Unavailability', 'Starts_Ends', 'Time_to_detect', 'Correction_time_reference', 'Time_to_solve', 'Detection_Method', 'Data_Lost', 'Data_Recovered', 'Data_generated_On']

df.to_csv(path+"data/usc_de_metrics_data_"+date_of_run+".csv", index=False)



