"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import json
import multiprocessing
import time
from typing import Tuple, List
import requests
from .utils import *
from .webhdfs_fetch_filecount import WebHDFSFileCount
from .webhdfs_fetch_time import WebHDFSFileTime

logger = logging.getLogger(__name__)


def get_paths_and_dbs(hdfs_config: dict, pipeline: str, cluster: str) -> Tuple[List, List]:
    """
    Fetch the database name and paths associated with a specific pipeline on a given cluster.

    @param hdfs_config: Configuration dictionary containing HDFS details.
    @param pipeline: Name of the pipeline.
    @param cluster: Name of the cluster.
    @return: A tuple containing a list of database names and paths.
    """
    pipeline_config = hdfs_config.get(pipeline, {})
    if pipeline == 'atlas_copco' and cluster == 'PgP1':
        paths = pipeline_config.get('PgP1_path', [])
        return [cluster], paths
    elif pipeline == 'atlas_copco' and cluster in ['HtvP', 'RtP2']:
        paths = pipeline_config.get('path', [])
        return [cluster], paths

    cluster_config = hdfs_config.get('clusters', {}).get(cluster, {}).get(pipeline, {})
    if pipeline == 'radar':
        return cluster_config.get('db', []), cluster_config.get('path', [])
    elif pipeline == 'smt':
        paths = pipeline_config.get('path', [])
        if cluster in ['CljP', 'JuP1', 'HtvP']:
            paths = paths + pipeline_config.get('ict_paths', [])
        if "smt_tmp_path" in cluster_config:
            return ["smt"], pipeline_config.get('smt_tmp_path', []) + paths
        else:
            return cluster_config, paths
    elif pipeline == "mes_dp":
        if cluster == "WujP":
            paths = pipeline_config.get('wujp_path', [])
        elif cluster == "CeaP":
            paths = pipeline_config.get('ceap_path', [])
        elif cluster == "CaP":
            paths = pipeline_config.get('cap_path', [])
        else:
            paths = pipeline_config.get('path', [])
        return cluster_config, paths
    elif pipeline == "mes_pdamda":
        if cluster == "CeaP":
            paths = pipeline_config.get('ceap_path', [])
        else:
            paths = pipeline_config.get('path', [])
        return cluster_config, paths
    elif pipeline == 'matdb' and cluster == 'SzhP1':
        return cluster_config, pipeline_config.get('szhp_paths', [])
    elif pipeline in ('vcu', 'webscada'):
        return cluster_config, pipeline_config.get(f'{cluster}_path', [])
    elif pipeline == 'mes' and cluster == 'NhP1':
        return cluster_config, pipeline_config.get('epm_path', []) + pipeline_config.get('path', [])
    return cluster_config, pipeline_config.get('path', [])


def build_locations(database: List[str], paths: List[str], pipeline: str) -> List[Tuple[str, str]]:
    """
    Build locations from database names and paths.

    @param database: List of database names.
    @param paths: List of paths.
    @param pipeline: Name of the pipeline.
    @return: List of tuples containing location paths and databases.
    """
    locations = []
    for db in database:
        for path in paths:
            if pipeline in ["webscada", "mes_dp", "mes_processes", "mes_pdamda", "mmpd", "rexroth",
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


def send_data_to_logstash(data: dict, logstash_info: dict) -> int:
    """
      Send data to the Logstash server.

      @param data: Data to be sent.
      @param logstash_info: Logstash server information including host and port.
      @return: HTTP status code of the Logstash response.
    """
    url = f"http://{logstash_info['host']}:{logstash_info['port']}"
    headers = {"Content-Type": "application/json", "Accept": "application/json"}

    logger.info(f"Sending data to Logstash host - {url},{data}")
    try:
        response = requests.put(url, data=json.dumps(data), headers=headers)
        response.raise_for_status()
        logger.info("Data successfully sent to Logstash")
    except requests.exceptions.RequestException as err:
        logger.error(f"Failed to send data to Logstash: {err}")
        return None

    return response.status_code

def fetch_hdfs_data(location, cluster: str, pipeline: str, db: str, hdfs_config):
    """
        Fetch HDFS data for a specific location, cluster, and pipeline, and send it to Logstash if applicable.
        @param location: The HDFS location to fetch data from.
        @param cluster: The name of the cluster.
        @param pipeline: The name of the data pipeline.
        @param db: The database associated with the location.
        @param hdfs_config: Configuration dictionary containing HDFS and Logstash details.
    """
    logger.info(f"Start fetch data - {location}")
    exclude_paths = get_yaml_config("config/exclude_paths.yaml")
    val = f"{pipeline}|{cluster}|{location}"
    logger.info(f"Checking {val} in exclude YAML file: {val in exclude_paths}")
    if val not in exclude_paths:
        logger.info(f"Start to fetch HDFS information for {location} in {cluster}")
        result_list = []
        file_time = WebHDFSFileTime(cluster)
        file_count = WebHDFSFileCount(cluster)
        lit1 = file_time.webhdfs_fetch_time(location, result_list, pipeline, db)
        lit2 = file_count.webhdfs_fetch_filecount(location, result_list, pipeline, db)
        combined_results = lit1 + lit2
        result = {k: v for res in combined_results for k, v in res.items()}

        if result and all(key in result for key in ['time_diff_min', 'file_size_mb']):
            logger.info(f"Final HDFS data for {cluster} cluster and {pipeline} pipeline: {result}")
            try:
                send_data_to_logstash(result, hdfs_config['logstash'])
            except Exception as e:
                logger.error(f"Failed to send data to Logstash: {e}")
        else:
            logger.warning("One or both keys are missing, or result is empty. Skipping Logstash.")
    else:
        logger.info(f"Location {location} is excluded.")


def hdfs_monitoring_main(hdfs_config: dict, pipeline: str) -> None:
    """
    Main function for HDFS monitoring, performing multithreaded operations and sending data to Logstash.

    @param hdfs_config: HDFS configuration dictionary.
    @param pipeline: Data pipeline name.
    """
    clusters = hdfs_config.get(pipeline, {}).get("clusters", [])
    logger.info(f"Pipeline clusters {clusters}")

    for cluster in clusters:
        database, paths = get_paths_and_dbs(hdfs_config, pipeline, cluster)
        locations = build_locations(database, paths, pipeline)
        processes = []
        for location, db in locations:
            process = multiprocessing.Process(target=fetch_hdfs_data,
                                              args=(location, cluster, pipeline, db, hdfs_config))
            processes.append(process)
            process.start()

        # Join processes to ensure all finish before exiting the function
        for process in processes:
            process.join()

        time.sleep(2)