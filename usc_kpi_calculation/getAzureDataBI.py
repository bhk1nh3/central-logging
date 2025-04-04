import datetime as dt
import logging
from azure.devops.connection import Connection
from msrest.authentication import BasicAuthentication
from azure.devops.v7_1.work_item_tracking.models import Wiql
from bs4 import BeautifulSoup
import pandas as pd
import numpy as np
import ae_msd
import json
import os
import pytz

import warnings
warnings.filterwarnings('ignore')

cet = pytz.timezone('CET')
ist = pytz.timezone('Asia/Kolkata')

off_set_days = 1
logger_instance = ae_msd.logger

today = dt.date.today()
#today = dt.datetime(2024,6,17)
#end = today - dt.timedelta(days=off_set_days)
end = today
start = dt.date(2024,6,1)
end_str = end.strftime("%Y-%m-%d")
start_str = start.strftime("%Y-%m-%d")

start_minute = dt.datetime(start.year, start.month, start.day, 0, 0, 0)
end_minute = dt.datetime(end.year, end.month, end.day, 23, 59, 59)
start_minute_str = start_minute.strftime("%Y-%m-%dT%H:%M:%SZ")
end_minute_str = end_minute.strftime("%Y-%m-%dT%H:%M:%SZ")

path = os.getcwd() + '/'

organization_url = 'https://dev.azure.com/AE-MSD/'

wit_client = ae_msd.make_connection(ae_msd.decrypt_password("PAT_BI")).clients.get_work_item_tracking_client()

query = "SELECT * FROM workitems WHERE "
query += "[System.WorkItemType] = 'BI Operations' AND"
query += " [System.State] != 'No Incident' AND"
query += " ([System.CreatedDate] >= '"+start_str+"'  AND [System.CreatedDate] <= '"+end_str+"')"
#query += "([Custom.End] >= '"+start_str+"' AND [Custom.End] <= '"+end_str+"'))"
query_wiql = Wiql(query=query)


#all data from azure devops that we need:
results = wit_client.query_by_wiql(query_wiql).work_items

#looping through each work item:
work_items = (wit_client.get_work_item(int(result.id)) for result in results)

print(work_items)
data = []
my_list = []

for work_item in work_items:
    row = []
    row.append(work_item.id)
    row.append(work_item.fields["System.WorkItemType"])
    row.append(work_item.fields["System.Title"])
    row.append(work_item.fields["System.State"])
    if("Microsoft.VSTS.Scheduling.StartDate" in work_item.fields):
        row.append(work_item.fields["Microsoft.VSTS.Scheduling.StartDate"])
    else:
        row.append("NA")
    if("Custom.EndDate" in work_item.fields):
        row.append(work_item.fields["Custom.EndDate"])
    else:
        row.append("NA")
    if("Custom.PipelineorApplication" in work_item.fields):
        row.append(work_item.fields["Custom.PipelineorApplication"])
    else:
        row.append("NA")
    if ("Custom.PlantName" in work_item.fields):
        row.append(work_item.fields["Custom.PlantName"])
    else:
        row.append("NA")
    if("Custom.IssueClassification" in work_item.fields):
        row.append(work_item.fields["Custom.IssueClassification"])
    else:
        row.append("NA")
    if("Custom.IssueType" in work_item.fields):
        row.append(work_item.fields["Custom.IssueType"])
    else:
        row.append("NA")
    if("Custom.DetectionMethod" in work_item.fields):
        row.append(work_item.fields["Custom.DetectionMethod"])
    else:
        row.append("NA")
    if("Custom.PriorityLevel" in work_item.fields):
        row.append(work_item.fields["Custom.PriorityLevel"])
    else:
        row.append("NA")
    if("Custom.Reporter" in work_item.fields):
        assignedto_field = work_item.fields["Custom.Reporter"]
        displayReporterNames  = assignedto_field['displayName']
        row.append(displayReporterNames)
    else:
        row.append("NA")
    if("Custom.TicketCreatedDate" in work_item.fields):
        row.append(work_item.fields["Custom.TicketCreatedDate"])
    else:
        row.append("NA")
    if("Custom.TicketResolvedon" in work_item.fields):
        row.append(work_item.fields["Custom.TicketResolvedon"])
    else:
        row.append("NA")
    if("Microsoft.VSTS.Scheduling.DueDate" in work_item.fields):
        row.append(work_item.fields["Microsoft.VSTS.Scheduling.DueDate"])
    else:
        row.append("NA")
    if("Custom.QuickFix" in work_item.fields):
        row.append(work_item.fields["Custom.QuickFix"])
    else:
        row.append("NA")
    if("Custom.NatureofResolution" in work_item.fields):
        row.append(work_item.fields["Custom.NatureofResolution"])
    else:
        row.append("NA")
    if("Custom.AppliedIRP" in work_item.fields):
        row.append(work_item.fields["Custom.AppliedIRP"])
    else:
        row.append("NA")
    if("Custom.PreventiveActionNeeded" in work_item.fields):
        row.append(work_item.fields["Custom.PreventiveActionNeeded"])
    else:
        row.append("NA")
    if("Custom.NextSteps" in work_item.fields):
        soup = BeautifulSoup(work_item.fields["Custom.NextSteps"], "html.parser")
        for data in soup(['style', 'script']):
            data.decompose()
        text=' '.join(soup.stripped_strings)
        row.append(text)
    else:
        row.append("NA")
    if("Custom.HorizontalDeployment" in work_item.fields):
        row.append(work_item.fields["Custom.HorizontalDeployment"])
    else:
        row.append("NA")
    if ("Custom.ResolutionStatus" in work_item.fields):
        row.append(work_item.fields["Custom.ResolutionStatus"])
    else:
        row.append("NA")
    if ("Custom.DataLost" in work_item.fields):
        row.append(work_item.fields["Custom.DataLost"])
    else:
        row.append("NA")
    if ("Custom.Datarecovered" in work_item.fields):
        row.append(work_item.fields["Custom.Datarecovered"])
    else:
        row.append("NA")
    if ("Custom.Routingrequired" in work_item.fields):
        row.append(work_item.fields["Custom.Routingrequired"])
    else:
        row.append("NA")
    if ("Custom.ResponsibleTeam" in work_item.fields):
        row.append(work_item.fields["Custom.ResponsibleTeam"])
    else:
        row.append("NA")
    if ("Custom.Ticketnumber" in work_item.fields):
        row.append(work_item.fields["Custom.Ticketnumber"])
    else:
        row.append("NA")
    if("System.AssignedTo" in work_item.fields):
        assignedto_field = work_item.fields["System.AssignedTo"]
        displayNames  = assignedto_field['displayName']
        row.append(displayNames)
    else:
        row.append("NA")
    if("Custom.RCA" in work_item.fields):
        soup = BeautifulSoup(work_item.fields["Custom.RCA"], "html.parser")
        for data in soup(['style', 'script']):
            data.decompose()
        text=' '.join(soup.stripped_strings)
        row.append(text)
    else:
        row.append("NA")
    data.append(row)

df = pd.DataFrame(data, columns=["ID","WorkItemType", "Title", "State", "StartDate_IST", "EndDate_IST", "PipelineOrApplication","PlantName", "IssueClassification", "IssueType", "DetectionSource", "PriorityLevel", "Reporter", "TicketCreatedDate_CET", "TicketResolvedOn_CET","DueDate", "QuickFix","NatureOfResolution","AppliedIRP","PreventionActionNeeded","NextSteps","HorizontalDeployment","ResolutionStatus","DataLost","Datarecovered","Routingrequired","ResponsibleTeam","Ticketnumber","AssignedTo","RCA"])

url_str = 'https://dev.azure.com/AE-MSD/Business%20Intelligence/_workitems/edit/'
url_list = [url_str + str(x) for x in df["ID"]]
df["Incident_URL"] = url_list
df['Title'] = df['Title'].str.replace("'","")

def parse_datetime(datetime_str):
    if datetime_str != 'NA' and datetime_str.strip():  # Check if the string is not empty or whitespace only
        try:
            return dt.datetime.strptime(datetime_str, "%Y-%m-%dT%H:%M:%S.%fZ")
        except ValueError:
            try:
                return dt.datetime.strptime(datetime_str, "%Y-%m-%dT%H:%M:%SZ")
            except ValueError:
                # Handle the case where the string does not match any of the expected formats
                return(" ")
    return None  # Return None if the string is empty or whitespace

def calculate_doing_duration(work_item_id):
    revisions = wit_client.get_revisions(work_item_id)
    total_duration_minutes = 0
    in_doing_state = False
    state_change_start_time = None

    for revision in revisions:
        fields = revision.fields
        state = fields.get('System.State')
        changed_date = fields.get('System.ChangedDate')

        if changed_date:
            #changed_date = datetime.strptime(changed_date, '%Y-%m-%dT%H:%M:%SZ')
             changed_date = parse_datetime(changed_date)

        if state == 'Doing':
            if not in_doing_state:
                # Entering 'Doing' state
                in_doing_state = True
                state_change_start_time = changed_date
        else:
            if in_doing_state:
                # Leaving 'Doing' state
                in_doing_state = False
                state_change_end_time = changed_date
                duration = (state_change_end_time - state_change_start_time).total_seconds() / 60  # Convert to minutes
                total_duration_minutes += duration

    # Check if currently in 'Doing' state
    if in_doing_state:
        state_change_end_time = dt.datetime.utcnow()
        duration = (state_change_end_time - state_change_start_time).total_seconds() / 60
        total_duration_minutes += duration

    return total_duration_minutes

df['Time_to_solve'] = df['ID'].apply(calculate_doing_duration)

# Function to convert CET to IST
def convert_cet_to_ist(cet_time_str):
    if cet_time_str == 'NA':
       return cet_time_str
    else:
       cet_time = parse_datetime(cet_time_str)
       cet_time = cet.localize(cet_time)  # Localize to CET
       ist_time = cet_time.astimezone(ist)  # Convert to IST
       return ist_time

# Apply the conversion function to the 'cet_time' column
df["TicketCreatedDate_IST"] = df["TicketCreatedDate_CET"].apply(convert_cet_to_ist)
df["TicketResolvedOn_IST"] = df["TicketResolvedOn_CET"].apply(convert_cet_to_ist)

def getResponseTime(df):
        df['Time_to_detect'] = 0.000
        for x in range(len(df["TicketCreatedDate_IST"])):
                if( df["EndDate_IST"][x] != " "):
                    df['Time_to_detect'][x] = df['time_diff'][x]
                    df['Time_to_detect'][x] = float(df['Time_to_detect'][x])

        return df

df["TicketCreatedDate_IST"]= df["TicketCreatedDate_IST"].dt.tz_localize(None)
df["TicketResolvedOn_IST"]= pd.to_datetime(df["TicketResolvedOn_IST"],errors='coerce').dt.tz_localize(None)
df["StartDate_IST"] = (df["StartDate_IST"].apply(parse_datetime)).dt.tz_localize(None)

df["time_diff"] = (pd.DatetimeIndex(df["TicketCreatedDate_IST"]) - pd.DatetimeIndex(df["StartDate_IST"]))/(dt.timedelta(hours=1))
df["time_diff"] = df["time_diff"].round(2)

df = getResponseTime(df)

df['Time_to_detect'] = np.where(df["Time_to_detect"] <= 0.00, "", df["Time_to_detect"])
#df['Time_to_detect'] = df['Time_to_detect'].round(2)

df["StartDate_IST"] = df["StartDate_IST"]+ pd.Timedelta(hours=2)
df["EndDate_IST"] = df["EndDate_IST"].apply(parse_datetime) + pd.Timedelta(hours=2)
df["TicketCreatedDate_IST"] = df["TicketCreatedDate_IST"] + pd.Timedelta(hours=2)
df["TicketCreatedDate_CET"] = df["TicketCreatedDate_CET"].apply(parse_datetime) + pd.Timedelta(hours=2)
df["TicketResolvedOn_IST"] = df["TicketResolvedOn_IST"] + pd.Timedelta(hours=2)
df["TicketResolvedOn_CET"] = df["TicketResolvedOn_CET"].apply(parse_datetime) + pd.Timedelta(hours=2)
df["Duedate_IST"] = df["DueDate"].apply(parse_datetime) + pd.Timedelta(hours=2)

#with pd.option_context('display.max_rows', None, 'display.max_columns', None):
#     print(df)

#to get populate the file name
year = str(today.year)
month = str(today.month)
date = str(today.day)
date_of_run = year + month + date

df["Data_generated_On"] = date_of_run

df = df.reindex(columns = ["ID","WorkItemType", "Title", "State", "StartDate_IST", "EndDate_IST", "PipelineOrApplication","PlantName", "IssueClassification", "IssueType", "DetectionSource", "PriorityLevel", "Reporter", "TicketCreatedDate_CET","TicketCreatedDate_IST","TicketResolvedOn_CET","TicketResolvedOn_IST","Duedate_IST", "QuickFix","NatureOfResolution","AppliedIRP","PreventionActionNeeded","NextSteps","HorizontalDeployment","ResolutionStatus","DataLost","Datarecovered","Routingrequired","ResponsibleTeam","Ticketnumber","AssignedTo","RCA","Incident_URL","Time_to_detect","Time_to_solve","Data_generated_On"])

df.columns = ["Incident_ID","WorkItemType","Title","State","StartDate_IST","EndDate_IST","PipelineOrApplication","PlantName","IssueClassification","IssueType","DetectionSource","PriorityLevel","Reporter","TicketCreatedDate_CET","TicketCreatedDate_IST","TicketResolvedOn_CET","TicketResolvedOn_IST","DueDate","QuickFix","NatureOfResolution","AppliedIRP","PreventionActionNeeded","NextSteps","HorizontalDeployment","ResolutionStatus","DataLost","Datarecovered","Routingrequired","ResponsibleTeam","RoutingTicketnumber","AssignedTo","RCA","Incident_URL","TimetoDetect","TimetoSolve","Data_generated_On"]

df.to_csv(path+"data/BI_azure_data_"+date_of_run+".csv", index=False)



