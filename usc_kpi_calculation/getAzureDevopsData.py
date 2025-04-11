import pandas as pd
import numpy as np
import datetime as dt
import logging
import logging.config
import os
from azure.devops.connection import Connection
from msrest.authentication import BasicAuthentication
from azure.devops.v7_1.work_item_tracking.models import Wiql
import ae_msd
from msrest import Configuration

import warnings
warnings.filterwarnings('ignore')

def get_start_end_dates():
    #last sunday (end) and monday before (start)
    today = dt.date.today()
    #today = dt.datetime(2024,10,7)
    offset = (today.weekday() - 6) % 7
    last_sunday = today - dt.timedelta(days=offset)
    monday_before = last_sunday - dt.timedelta(days=6)
    return (monday_before, last_sunday)

#The obtained dates are stored in this variables respectively
start, end = get_start_end_dates()

#Formatting obtained date in string
end_str = end.strftime("%Y-%m-%d")
start_str = start.strftime("%Y-%m-%d")

#Formatting start and end time for the dates
start_minute = dt.datetime(start.year, start.month, start.day, 0, 0, 0)
end_minute = dt.datetime(end.year, end.month, end.day, 23, 59, 59)
start_minute_str = start_minute.strftime("%Y-%m-%dT%H:%M:%SZ")
end_minute_str = end_minute.strftime("%Y-%m-%dT%H:%M:%SZ")

#Base path initiasiation
path = os.getcwd() + '/'

#Base log settings
logger=ae_msd.loggingConfigSupplier()
logger.info("started getting azure devops data")

#this needs to be updated regularly
#The below is the token used inorder to access the Azure Devops data
#personal_access_token = 'wl55gtsbm4ywwo5ikc3i72y4zaqsfbrdas7rjdgtbgiwmws7ol7q'
organization_url = 'https://dev.azure.com/AE-MSD'

#Credentails matching technique with the Azure Devops apis

#credentials = BasicAuthentication('', personal_access_token)
#connection = Connection(base_url=organization_url, creds=credentials)
#connection.verify = False

wit_client = ae_msd.make_connection(ae_msd.decrypt_password("PAT_USC")).clients.get_work_item_tracking_client()

#Query to derive the Incidents data
query = "SELECT * FROM workitems WHERE [System.WorkItemType]='Incident' AND "
query += "[Custom.NatureofIncident] <> 'No Production' AND [Custom.StopDataFlow] = True AND [System.State] <> 'No Incident' AND "
query += "(([Custom.Starts] >= '"+start_str+"'  AND [Custom.Starts] <= '"+end_str+"') OR " 
query += "([Custom.End] >= '"+start_str+"' AND [Custom.End] <= '"+end_str+"'))" 
query_wiql = Wiql(query=query)

#all data from azure devops that we need:
results = wit_client.query_by_wiql(query_wiql).work_items

#looping through each work item:
work_items = (wit_client.get_work_item(int(result.id)) for result in results)

data = []
my_list = []

#Appending the array with required obatined from the query
for work_item in work_items:
    row = []
    row.append(work_item.id)
    #print(work_item.id)
    row.append(work_item.fields["System.Title"])
    if("Custom.Starts" in work_item.fields):
        row.append(work_item.fields["Custom.Starts"])
    else:
        row.append(start_minute_str)
    if("Custom.End" in work_item.fields):
        row.append(work_item.fields["Custom.End"]) 
    else:
        row.append(end_minute_str)
    row.append(work_item.fields["Custom.Cluster2"])
    row.append(work_item.fields["Custom.Pipeline"])
    row.append(work_item.fields["Custom.PipelineType2"])
    data.append(row)

#one pandas dataframe with all the results
df = pd.DataFrame(data, columns=["ID", "Title", "Starts", "End", "Cluster2", "Pipeline", "PipelineType2"])
df = df.replace("SzhP", "SzhP1") #official name of Suzhou plant ends with a 1

#Dataframes with start and end data
df["Starts"] = np.where(df["Starts"]<start_minute_str, start_minute_str, df["Starts"])
df["End"] = np.where(df["End"]>end_minute_str, end_minute_str, df["End"])

#append a colum with incident start and incident end to the dataframe:
start_ts_list = [dt.datetime.strptime(x, "%Y-%m-%dT%H:%M:%SZ") for x in df["Starts"]]
end_ts_list = [dt.datetime.strptime(x, "%Y-%m-%dT%H:%M:%SZ") for x in df["End"]]
df["Start_ts"] = start_ts_list
df["End_ts"] = end_ts_list

#make the dataframe more "beautiful":-)
cluster_pipeline_df = df[["Cluster2", "PipelineType2", "Pipeline"]].drop_duplicates().sort_values(["Cluster2", "PipelineType2", "Pipeline"]).reset_index(drop=True)

#order incidents by cluster - pipeline-type
cluster2type2pipeline2incident_data = {}
cluster2type2all_pipelines_incident_data = {}
for index, row in cluster_pipeline_df.iterrows():
    cluster = row["Cluster2"]
    pip_type = row["PipelineType2"]
    pipeline = row["Pipeline"]
    selected_df = df[(df["Cluster2"] == cluster) & (df["PipelineType2"] == pip_type) & ((df["Pipeline"] == pipeline) | (df["Pipeline"] == "All Pipelines"))]
    #only "all-Pipeline" incidents
    #if there are multiple "all pipeline incidents" the first list of pliplines (selected_df) gets overwritten --> not counting the correct number of incidents!
    if((selected_df.shape[0]==1) & (selected_df["Pipeline"].iloc[0]=="All Pipelines")):
        type2all_pipelines_incident_data = {}
        if(cluster in cluster2type2all_pipelines_incident_data):
            type2all_pipelines_incident_data = cluster2type2all_pipelines_incident_data[cluster]
        else:
            cluster2type2all_pipelines_incident_data[cluster] = type2all_pipelines_incident_data
        type2all_pipelines_incident_data[pip_type] = selected_df
    #all individual incidents per cluster and pipeline-type 
    else:
        type2pipeline2incident_data = {}
        if(cluster in cluster2type2pipeline2incident_data):
            type2pipeline2incident_data = cluster2type2pipeline2incident_data[cluster]
        else:
            cluster2type2pipeline2incident_data[cluster] = type2pipeline2incident_data
        pipeline2incident_data = {}
        if(pip_type in type2pipeline2incident_data):
            pipeline2incident_data = type2pipeline2incident_data[pip_type]
        else:
            type2pipeline2incident_data[pip_type] = pipeline2incident_data
        pipeline2incident_data[pipeline] = selected_df

#get a list of all active pipelines
pipelines_df = pd.read_csv(path+"data/system_plant_dbs.csv")

#get number of pipelines per cluster
plant2pipelines_count =  pipelines_df.groupby(["plant", "system"]).count().reset_index()

def getDowntimePercent(df, start_time, end_time): 
    #creating a table with a row for each minute of the time frame considered
    date_index = pd.date_range(start=start_time, end=end_time, freq="min")
    dates_df = pd.DataFrame(index=date_index)
    dates_df["downtime"] = np.zeros((len(date_index),1))
    #get start and end date for each incident
    all_np = df[["Start_ts", "End_ts"]].sort_values("Start_ts").values
    #put a one in the downtime column if an incident happend during that minute
    for index, row in dates_df.iterrows():
        for incident in all_np:
            if((incident[0]<=index) & (index<=incident[1])):
                row["downtime"] = 1

    #get downtime percentage
    downtime = dates_df["downtime"].sum() / len(dates_df)
    return downtime

data = []
for index, row in plant2pipelines_count.iterrows():
    cluster = row["plant"] 
    pip_type = row["system"]
    num_pipelines = row["database"]
    all_pipelines_downtime = 0
    num_pips_with_incidents = 0
    sum_pipelines_downtime = 0
    num_incidents = 0
    #get downtime for for incidents that touch all-pipelines 
    if(cluster in cluster2type2all_pipelines_incident_data):
        type2all_pipelines_incident_data = cluster2type2all_pipelines_incident_data[cluster]
        if(pip_type in type2all_pipelines_incident_data):
            all_pipelines_incident_data = type2all_pipelines_incident_data[pip_type]
            all_pipelines_downtime = getDowntimePercent(all_pipelines_incident_data, start_minute, end_minute)
            num_pips_with_incidents = num_pipelines
    #get num incidents and downtime for individual pipelines in a cluster      
    if(cluster in cluster2type2pipeline2incident_data):
        type2pipeline2incident_data = cluster2type2pipeline2incident_data[cluster]
        if(pip_type in type2pipeline2incident_data):
            pipeline2incident_data = type2pipeline2incident_data[pip_type]
            num_pips_with_incidents = len(pipeline2incident_data.keys())
            for pip, incident_df in pipeline2incident_data.items():
                sum_pipelines_downtime += getDowntimePercent(incident_df, start_minute, end_minute)
                num_incidents += len(incident_df)
    missing_pipelines = num_pipelines - num_pips_with_incidents

    downtime = (sum_pipelines_downtime + missing_pipelines * all_pipelines_downtime) / num_pipelines
    data.append([cluster, pip_type, num_pipelines, num_incidents, 1 - downtime])

result_df = pd.DataFrame(data, columns=["plant", "system", "num_pipelines", "num_incidents", "uptime_percent"])
result_df["start_date"] = start
result_df["end_date"] = end

#Send old file to last weeks data
#Removing the existing file if exists
try:
    os.remove(path+"data/last_weeks_data/incident_data.csv")
except FileNotFoundError:
    logging.error("The file was not found in the location : "+path+"data/last_weeks_data/incident_data.csv")
    logging.exception("The file was not found in the location : "+path+"data/last_weeks_data/incident_data.csv")
    print("The file was not found in the location : "+path+"data/last_weeks_data/incident_data.csv")

try:
    os.rename(path+"data/incident_data.csv", path+"data/last_weeks_data/incident_data.csv")
except FileNotFoundError:
    logging.error("The file was not found in the location : "+path+"data/last_weeks_data/incident_data.csv")
    logging.exception("The file was not found in the location : "+path+"data/last_weeks_data/incident_data.csv")
    print("The file was not found in the location : "+path+"data/last_weeks_data/incident_data.csv")

#write out new file
result_df.to_csv(path+"data/incident_data.csv", index=False)

# write out new file with the appended start_str date
output_filename = path + "data/incident_data_" + start_str + ".csv"
result_df.to_csv(output_filename, index=False)

# Logging information about the created file
log_filename = path + "logs/azureincident_data_creation.log"
logging.basicConfig(filename=log_filename, level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Construct the log message with the desired information
log_message = f"{start_str}: {os.path.basename(output_filename)}"

# Log the message to the configured log file
logging.info(log_message)

logging.info("finished getting azure devops data")
