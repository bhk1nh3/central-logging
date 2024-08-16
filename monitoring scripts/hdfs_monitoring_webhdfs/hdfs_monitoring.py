"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

"""
this module contains functions needed to monitor the hdfs paths by calling webhdfs
rest API call

Rest API used
    -  https://<host:port>/webhdfs/v1/<path>?op=LISTSTATUS
    -  https://<host:port>/webhdfs/v1/<path>?op=GETCONTENTSUMMARY

For each hdfs paths the above Rest API calls are made using the Multithreading and
the below is the final return dict
             {
                "pathsuffix": ....
                "modified_time_milliseconds": ...
                "recent_updated": ....
                "cluster_time_millisecond": ....
                "current_plant_time": ....,
                "type": .....
                "filename": ......
                "time_diff_min": ....
                "pipeline": .....
                "location": .....
                "database": .....
                "cluster": ......
                'file_count': .....
                'space_consumed_tb': ....
             }

This return dict is sent to the Logstash using below host and port
Logstash host and port
     - http://{host}:{port}
"""
import argparse
import json
import os
import sys
import time
from os import system
from sys import platform
from threading import Thread

import pendulum
import requests
import yaml

from cluster_functions import Cluster
from krb_functions import webhdfs_api_call


def exclude_paths(location: str, cluster: str, pipeline: str) -> bool:
    """
    Check if the current HDFS path is present in the exclude YAML file.
    The function reads the exclude paths from the 'msd_airflow_common/variable_files/exclude_paths.yml'
    file and checks if the combination of pipeline, cluster, and location (specified by temp_key) is
    present in the exclude paths.
    If found, the function returns True, indicating that the path should be ignored. Otherwise,
    it returns False.

    Parameters:
    - location (str): The location or directory in HDFS.
    - cluster (str): The Hadoop cluster name.
    - pipeline (str): The name of the data pipeline.

    Returns:
    bool: True if the specified path (combination of pipeline, cluster, and location) is present
          in the exclude YAML file; False otherwise.
    """
    flag = False
    path = "variable_files/exclude_paths.yaml"
    temp_key = pipeline + "|" + cluster + "|" + location
    exclude_path = get_yaml_config(path)
    if temp_key in exclude_path.keys():
        flag = True
    return flag


def get_latency(pipeline_cluster: str, directory_path: str, pipeline: str) -> int:
    latency = 60
    path = "variable_files/latency_paths.yaml"
    if pipeline == "matdb":
        latency = 1440
    else:
        temp_key = pipeline + "|" + pipeline_cluster + "|" + directory_path
        latency_paths = get_yaml_config(path)
        if temp_key in latency_paths.keys():
            latency = latency_paths[temp_key]
    return latency


def hdfs_monitoring_main(hdfs_config: dict, pipeline: str) -> None:
    """
    Main function for HDFS monitoring, running LISTSTATUS and GETCONTENTSUMMARY API calls in threads.
    This function iterates through clusters associated with the specified pipeline in the HDFS configuration.
    For each cluster, it retrieves the database and paths, builds locations, and checks if each location is
    excluded.
    If not excluded, it performs webHDFS multithreading, logs the result, and sends the data to Logstash.

     Parameters:
    - hdfs_config (dict): A dictionary containing HDFS configuration information.
    - pipeline (str): The name of the data pipeline.

    Returns:
    None
    """
    pipeline_clusters = hdfs_config.get(pipeline).get("clusters")
    for pipeline_cluster in pipeline_clusters:
        database, paths = get_paths_and_dbs(hdfs_config, pipeline, pipeline_cluster)
        print(database, paths)
        locations = build_locations(database, paths, pipeline)
        print(locations)
        for location, db in locations:
            flag = exclude_paths(location, pipeline_cluster, pipeline)
            if flag is False:
                result = webhdfs_multithreading(location, pipeline_cluster, pipeline, db)
                if result and 'time_diff_min' in result and 'file_size_mb' in result:
                    print(f"Output Record: {result}")
                    try:
                        send_data_to_logstash(result)
                    except Exception as e:
                        print(f"Failed to send data to Logstash: {e}")
                else:
                    print("One or both keys are missing or result is empty. Skipping Logstash.")

            else:
                print(f"Location {location} is excluded based on the flag.")
            time.sleep(2)


def send_data_to_logstash(final: dict) -> int:
    """
    Sends the output data to the Logstash server using REST API.
    This function constructs the Logstash server URL, sends the provided data using a PUT request,
    and logs the success or any HTTP error encountered.

    Parameters:
    - final: The data to be sent to Logstash.

    Returns:
    None
    """
    host, port = "si0vmc3048.de.bosch.com", 5063
    url = f'http://{host}:{port}'
    print("Sending data to logstash")
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    try:
        response = requests.put(url, data=json.dumps(final), headers=headers)
        response.raise_for_status()
        print("success")
    except requests.exceptions.HTTPError as err:
        print(err)
    return response


def get_timezone(cluster_name: str, milliseconds: int) -> str:
    """
     Convert milliseconds to a formatted timestamp in the local time zone of the specified cluster.
     The function relies on the Cluster class to get the time zone information for the specified cluster.
    The timestamp is converted to a Pendulum DateTime object, and then formatted as a string in
    the 'YYYY-MM-DD HH:mm:ss' format.

    Parameters:
        cluster_name (str): The name of the cluster for which the local time zone will be determined.
        milliseconds (int): The timestamp in milliseconds to be converted.

    Returns:
        str: A string representing the formatted timestamp in the local time zone of the cluster.
    """
    cluster = Cluster(cluster_name)
    timezone = cluster.get_timezone()
    dt_local_time = pendulum.from_timestamp(milliseconds / 1000.0, tz='UTC').in_tz(timezone)
    formatted_time = dt_local_time.format('YYYY-MM-DD HH:mm:ss')
    return formatted_time


def webhdfs_multithreading(directory_path: str, cluster: str, pipeline: str, db: str) -> dict:
    """
    Run webHDFS fetch operations concurrently using multithreading.
    This function utilizes multithreading to concurrently execute webHDFS_fetch_time
    and webHDFS_fetch_filecount functions on the specified directory_path.
    The results from each thread are combined into a single dictionary and returned.

    Parameters:
    - directory_path (str): The HDFS directory path for the operations.
    - cluster (str): The Hadoop cluster name.
    - pipeline (str): The name of the data pipeline.
    - database (str): The database associated with the pipeline.

    Returns:
    dict: A dictionary containing the merged results of webHDFS fetch operations.
    """
    threads = []
    combined_results = []
    for function in [webhdfs_fetch_time, webhdfs_fetch_filecount]:
        result_list = []
        process = Thread(target=function, args=[directory_path, result_list, cluster, pipeline, db])
        process.start()
        threads.append((process, result_list))

    for process, result_list in threads:
        process.join()
        combined_results.extend(result_list)

    merged_dict = {}
    for result_dict in combined_results:
        merged_dict.update(result_dict)
    return merged_dict


def parse_time_json_data(response, cluster_name: str, directory_path: str,
                         pipeline: str, pipeline_cluster: str, db: str) -> dict:
    """
    Parse JSON data from a webHDFS LISTSTATUS response to extract information about the most recent file.
    This function checks the length of the response, ignores the "_spark_metadata" file if present,
    and sorts the directories based on modification time to extract information about the most recent file.

    Parameters:
    - response: The JSON response from a webHDFS API call.
    - cluster_name (str): The name of the Hadoop cluster.
    - directory_path (str): The HDFS directory path.
    - pipeline (str): The name of the data pipeline.
    - pipeline_cluster (str): The cluster associated with the pipeline.
    - database (str): The database associated with the pipeline.

    Returns:
    dict: A dictionary containing information about the most recent file in the directory.
    """
    recent_file_info = {}
    directory = {}
    try:
        directories = response.json().get("FileStatuses", {}).get("FileStatus", [])
        if directories:
            if len(directories) == 1:
                directory = directories[0]
            else:
                filtered_directories = [directory for directory in directories
                                        if directory["pathSuffix"] != "_spark_metadata"]
                if filtered_directories:
                    sorted_directories = sorted(filtered_directories,
                                                key=lambda x: x.get("modificationTime", 0),
                                                reverse=True)
                    directory = sorted_directories[0]
                else:
                    print("No valid directories found in the list")

            modified_time_milliseconds = directory.get("modificationTime", 0)
            tim_diff, clustertime_millisecond, clustertime_format = get_time_difference(
                modified_time_milliseconds, cluster_name)
            time_format = get_timezone(cluster_name, modified_time_milliseconds)
            latency = get_latency(pipeline_cluster, directory_path, pipeline)
            recent_file_info = {
                "pathsuffix": directory.get("pathSuffix", ""),
                "modified_time_milliseconds": modified_time_milliseconds,
                "recent_updated": time_format,
                "cluster_time_millisecond": clustertime_millisecond,
                "current_plant_time": clustertime_format,
                "type": directory.get("type", ""),
                "filename": f"{directory_path}/{directory.get('pathSuffix', '')}",
                "time_diff_min": tim_diff,
                "pipeline": pipeline,
                "location": directory_path,
                "database": db,
                "latency": latency,
                "cluster": pipeline_cluster
            }
    except json.decoder.JSONDecodeError as e:
        print("Error decoding JSON response: %s", {str(e)})
    return recent_file_info


def webhdfs_fetch_time(directory_path: str, result_list: list, pipeline_cluster: str,
                       pipeline: str, db: str) -> list:
    """
    Execute LISTSTATUS to fetch path information, parse the response, and append the result to a list.
    This function performs a LISTSTATUS API call to retrieve path information from the specified
    HDFS directory.
    The response is then passed to the 'parse_time_json_data' function, and the
    resulting information is appended to the provided result_list.

    Parameters:
    - directory_path (str): The HDFS directory path for the LISTSTATUS operation.
    - result_list (list): A list to which the parsed results will be appended.
    - pipeline_cluster (str): The Hadoop cluster associated with the pipeline.
    - pipeline (str): The name of the data pipeline.
    - database (str): The database associated with the pipeline.

    Returns:
    list: A list containing dictionaries with information about the most recent file in the directory.
    """
    cluster_name = "SzhP1" if pipeline_cluster == "WujP" else pipeline_cluster
    cluster = Cluster(cluster_name)
    MAX_RETRIES = 3
    retries = 0
    connected = False
    for name_node in cluster.get_webhdfs_urls():
        while retries <= MAX_RETRIES and connected == False:
            print("Trying cluster name node %s:", {name_node})
            try:
                response = webhdfs_api_call(protocol_node_port=name_node, path=directory_path,
                                            api_endpoint="?op=LISTSTATUS")
                if response.status_code == 200:
                    connected = True
                    result = parse_time_json_data(response, cluster_name, directory_path,
                                                  pipeline, pipeline_cluster, db)
                    result_list.append(result)
                    print("Output Record: %s", result)
                    return result_list
            except Exception as e:
                print("Error during the API request: %s", {str(e)})

            retries = retries + 1
            time.sleep(2)
            continue
        break


def parse_filecount_json_data(response) -> dict:
    """
    Parse the JSON response from weHDFS GETCONTENTSUMMARY to extract file count
    and space consumed information.
    This function extracts file count and space consumed information from the provided JSON response
    and returns a dictionary in the required format.

    Parameters:
    - response: The JSON response from a webHDFS API call.

    Returns:
    dict: A dictionary containing the parsed file count and space consumed information.
    """
    result_dict = {}
    try:
        json_data = response.json()
        file_size_mb = json_data.get('ContentSummary', {}).get('length', 0) / (2 ** 20)
        result_dict = {
            'file_count': json_data.get('ContentSummary', {}).get('fileCount', 0),
            'file_size_mb': file_size_mb
        }
        print("result")
    except json.decoder.JSONDecodeError as e:
        print("Error decoding JSON response: %s", {str(e)})
    return result_dict


def webhdfs_fetch_filecount(directory_path: str, result_list: list,
                            pipeline_cluster: str, pipeline: str, db: str):
    """
    Execute GETCONTENTSUMMARY to fetch the summary of the path and append the result to the list.
    his function performs a GETCONTENTSUMMARY API call to retrieve the summary of the specified
    HDFS directory.
    The response is then passed to the 'parse_filecount_json_data' function, and
    the resulting information is appended to the provided result_list.

    Parameters:
    - directory_path (str): The HDFS directory path for the GETCONTENTSUMMARY operation.
    - result_list (list): A list to which the parsed file count and space consumed
      information will be appended.
    - pipeline_cluster (str): The Hadoop cluster associated with the pipeline.
    - pipeline (str): The name of the data pipeline.
    - database (str): The database associated with the pipeline.

    Returns:
    list: A list containing dictionaries with parsed file count and space consumed information.
    """
    cluster_name = "SzhP1" if pipeline_cluster == "WujP" else pipeline_cluster
    cluster = Cluster(cluster_name)
    MAX_RETRIES = 3
    retries = 0
    connected = False
    for name_node in cluster.get_webhdfs_urls():
        while retries <= MAX_RETRIES and connected == False:
            print("Trying cluster name node: %s", {name_node})
            print("pipeline: %s", {pipeline})
            print("Database is: %s", {db})
            try:
                response = webhdfs_api_call(protocol_node_port=name_node, path=directory_path,
                                            api_endpoint="?op=GETCONTENTSUMMARY")
                if response.status_code == 200:
                    connected = True
                    result = parse_filecount_json_data(response)
                    result_list.append(result)
                    print("Output Record: %s", result)
                    return result_list
            except Exception as e:
                print("Error during the API request: %s", {str(e)})
            retries = retries + 1
            time.sleep(2)
            continue
        break


def get_time_difference(modified_time: int, cluster_name: str) -> (int, int, str):
    """
    Calculate the time difference between the modification time and the current time of a specified cluster.
    The function uses the Cluster class to get the current timestamp and time zone of the specified cluster.
    The time difference is calculated in minutes and rounded to the nearest integer.
    The formatted local time is obtained using the get_timezone function.

    parameters:
        modified_time (int): The timestamp of the modification time in milliseconds.
        cluster_name (str): The name of the cluster for which the time difference is calculated.

    Returns:
         int: time difference
         int: cluster time in milliseconds
         str: current cluster time in the time format
    """
    current_cluster_ms = Cluster(cluster_name).get_cur_local_timestamp().int_timestamp * 1000
    current_cluster_format = get_timezone(cluster_name, current_cluster_ms)
    time_diff = round(abs(current_cluster_ms - modified_time) / 60000)
    return time_diff, current_cluster_ms, current_cluster_format


def get_paths_and_dbs(hdfs_config: dict, pipeline: str, cluster: str) -> (list, list):
    """
    Fetch the database name and paths associated with a specific pipeline on a given cluster.
    The function interprets the provided HDFS configuration dictionary to extract information
    relevant to the specified pipeline and cluster combination.
    The returned lists may be empty if no relevant information is found.

    Parameters:
        hdfs_config (dict): The configuration dictionary containing HDFS details for
                             various clusters and pipelines.
        pipeline (str): The name of the pipeline for which paths and databases are to be fetched.
        cluster (str): The name of the cluster for which the paths and databases are to be retrieved.
    Returns:
        list: The database names associated with the specified pipeline and cluster.
        list: The paths associated with the specified pipeline and cluster.
    """
    cluster_config = hdfs_config.get('clusters').get(cluster, {}).get(pipeline, {})
    pipeline_config = hdfs_config.get(pipeline, {})
    if pipeline == 'radar':
        return cluster_config.get('db', []), cluster_config.get('path', [])
    elif pipeline == 'matdb' and cluster == 'SzhP1':
        return cluster_config, pipeline_config.get('szhp_paths', [])
    elif pipeline in ('vcu', 'webscada', 'activealignment'):
        return cluster_config, pipeline_config.get(f'{cluster}_path', [])
    elif pipeline == 'mes_dp' and cluster == 'WujP':
        return cluster_config, pipeline_config.get('wujp_path', [])
    elif pipeline == 'mes' and cluster == 'NhP1':
        return (cluster_config, pipeline_config.get('epm_path') +
                pipeline_config.get('path'))
    else:
        return cluster_config, pipeline_config.get('path', [])


def build_locations(database: list, paths: list, pipeline: str) -> (list, str):
    """
    Build a list of locations based on the provided database, paths, and pipeline information.
    The function iterates through each combination of database and paths, constructing locations based
    on the pipeline type.

    Parameters:
        database (str): The name of the database for which locations are to be built.
        paths (str): The paths associated with the specified database and pipeline.
        pipeline (str): The name of the pipeline for which locations are to be constructed.

    Returns:
        list: A list of locations derived from the combination of the provided database, paths, and pipeline.
    """
    locations = []
    for db in database:
        for path in paths:
            if pipeline in ["webscada", "mes_dp", "mes_processes", "activealignment", "mes_pdamda", "mmpd", "rexroth",
                            "atlas_copco"]:
                location = path
            elif pipeline == "mws":
                location = f"proc/{path}{db}"
            elif pipeline == "mes" and "mes_processes" in path:
                location = path
            else:
                location = f"proc/{db}{path}"
            locations.append((location, db))
    return locations


def get_cli_arguments() -> str:
    """
        Extract the pipeline argument passed to function during cli call
    """
    cli_parser = argparse.ArgumentParser()
    cli_parser.add_argument("--pipeline", dest="pipeline", required=True)
    value = vars(cli_parser.parse_args())
    return value['pipeline']


def get_cur_path() -> str:
    """
    Return the current directory path based on platform
    """
    if platform != "win32":
        path = str(os.path.abspath(os.getcwd())) + "/"
    else:
        path = str(os.path.dirname(__file__)) + "\\"
    return path


def get_yaml_config(file_name) -> dict:
    """
    Reading the below details from dir_path yaml file
    -> host information for specific cluster
    """
    full_path = os.path.join(get_cur_path(), file_name)
    with open(full_path, 'r') as file:
        data = yaml.load(file, Loader=yaml.FullLoader)
    return data


if __name__ == "__main__":
    """
    Call the multiprocess fucntion to start parallel execution
    Once it completed it wait for 30s and kill the process
    """
    if sys.platform != "win32":
        system(f"kinit dte1nh3@APAC.BOSCH.COM -k -t /hdfs_monitoring/dte1nh3.keytab")

    file_name = "variable_files/hdfs_paths.yaml"
    hdfs_config = get_yaml_config(file_name)
    print(hdfs_config)
    pipeline = get_cli_arguments()
    print(pipeline)
    hdfs_monitoring_main(hdfs_config, pipeline)
    # result,pid = hdfs_monitoring_main()
