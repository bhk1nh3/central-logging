import os
from datetime import datetime
import schedule

# Define a global variable to track if the job was successful
job_successful = False

# Function to execute each script
def run_script(script_path):
    global job_successful
    print(f"Running job for {script_path} at", datetime.now())
    try:
        # Execute your job logic (run the Python script)
        os.system(f"/opt/miniconda/bin/python {script_path}")
        job_successful = True
    except Exception as e:
        print(f"Error executing {script_path}: {e}")
        job_successful = False

    # Log the success/failure of the job
    if job_successful:
        print(f"{script_path} was successful.")
    else:
        print(f"{script_path} failed.")

# Schedule each script at a specific time
def job1():
    run_script('getAzureDevopsData.py')
    current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"Running job1 at {current_time}")

def job2():
    run_script('getAzureOnlyIncidentData.py')
    current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"Running job2 at {current_time}")

def job3():
    run_script('getAzureDataUSCDE.py')
    current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"Running job3 at {current_time}")

def job4():
    run_script('getKpiResponseTime.py')
    current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"Running job4 at {current_time}")

def job5():
    run_script('getMWSKPICompleteness.py')
    current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"Running job5 at {current_time}")
	
def job6():
    run_script('writeAzureDevopsDataToDatabase.py')
    current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"Running job6 at {current_time}")

def job7():
    run_script('writeAzureOnlyIncidentsData.py')
    current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"Running job7 at {current_time}")

def job8():
    run_script('writeAzureDataUSCDE.py')
    current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"Running job8 at {current_time}")

def job9():
    run_script('writeKpiResponseTime.py')
    current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"Running job9 at {current_time}")

def job10():
    run_script('writeMWSKPICompletenessData.py')
    current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"Running job10 at {current_time}")

def job11():
    run_script('getAzureDataBI.py')
    current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"Running job11 at {current_time}")
    
def job12():
    run_script('writeAzureDataBI.py')
    current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"Running job12 at {current_time}")

# Schedule each script at different times
schedule.every().monday.at("17:35").do(job1)
schedule.every().monday.at("17:35").do(job2)
schedule.every().monday.at("17:35").do(job3)
schedule.every().monday.at("17:35").do(job4)
schedule.every().monday.at("07:30").do(job5)

schedule.every().monday.at("19:00").do(job6)
schedule.every().monday.at("19:00").do(job7)
schedule.every().monday.at("19:00").do(job8)
schedule.every().monday.at("19:00").do(job9)
schedule.every().monday.at("09:00").do(job10)
# Schedule the job to run every day at 9:30 AM
schedule.every().day.at("05:30").do(job11)
schedule.every().day.at("05:50").do(job12)
# Run the scheduler
while True:
    schedule.run_pending()

