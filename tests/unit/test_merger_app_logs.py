
""" Unit tests for functions Merger_Application_Log _Monitoring
"""

# 3rd party libraries
import os
import sys

# adding the smt merger script folder to sys path for accessing the file
currentdir = os.getcwd()
spark_path = currentdir + "\spark_batch_monitoring\smt_merger_log_monitoring"
sys.path.insert(0, spark_path)
print("Directory path:",spark_path)

# Own
from spark_merger_job_logs  import *

""" plant  : Cluster name
    applications : list of merger application for which needs to fetch logs
    grep list : keyword for filtering the smt merger logs eg: loggerclass name
"""

plant = {
 "an": {"plant":"AnP","applications":["AnP.main.smt.parquet.merger.conf","AnP.main.spi.text.merger.conf_application.conf"],"greplist":["'Spark application started'"]},
 "htv": {"plant":"HtvP","applications":["HTVP.main.smt.parquet.merger.conf","HTVP.main.spi.text.merger.conf_application.conf"],"greplist":["-E 'ERROR | WARN'"]}

}    

test_plant = plant["htv"]
print(test_plant)

spark_main(test_plant['plant'],test_plant['applications'],test_plant['greplist'])