"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

from typing import Tuple, List

from config.logging_setup import setup_logging

logger = setup_logging()


def get_paths_and_dbs(hdfs_config: dict, pipeline: str, cluster: str) -> Tuple[List, List]:
    """
    Fetch the database name and paths associated with a specific pipeline on a given cluster.

    @param hdfs_config: Configuration dictionary containing HDFS details.
    @param pipeline: Name of the pipeline.
    @param cluster: Name of the cluster.
    @return: A tuple containing a list of database names and paths.
    """
    cluster_config = hdfs_config.get('clusters', {}).get(cluster, {}).get(pipeline, {})
    pipeline_config = hdfs_config.get(pipeline, {})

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
        elif cluster == "AdP":
            paths = pipeline_config.get('adp_path', [])
        elif cluster == "CeaP_AnP":
            paths = pipeline_config.get('ceap_path', [])
        else:
            paths = pipeline_config.get('path', [])
        return cluster_config, paths

    elif pipeline == 'matdb' and cluster == 'SzhP1':
        return cluster_config, pipeline_config.get('szhp_paths', [])
    elif pipeline in ('vcu', 'webscada', 'activealignment'):
        return cluster_config, pipeline_config.get(f'{cluster}_path', [])
    elif pipeline == 'mes_dp' and cluster == 'WujP':
        return cluster_config, pipeline_config.get('wujp_path', [])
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
