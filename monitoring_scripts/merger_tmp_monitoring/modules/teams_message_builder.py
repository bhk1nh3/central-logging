
"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import sys
import pandas as pd
import requests
from typing import List, Dict, Tuple

from config.logging_setup import setup_logging
from utils.utils import *
logger = setup_logging()


def group_records_by_pipeline_and_cluster(records: List[Dict[str, str]]) -> Dict[str, Dict[str, List[Dict[str, str]]]]:
    """
    Groups records by pipeline and cluster.
    @param records: List of monitoring records.
    @return: A dictionary of grouped records by pipeline and cluster.
    """
    logger.debug("Grouping records by pipeline and cluster.")
    grouped_records = {}
    for record in records:
        pipeline, cluster = record['pipeline'], record['cluster']
        grouped_records.setdefault(pipeline, {}).setdefault(cluster, []).append(record)
    logger.info(f"Grouped {len(records)} records into {len(grouped_records)} pipelines.")
    return grouped_records


def create_reports(grouped_records: Dict[str, Dict[str, List[Dict[str, str]]]], max_size_bytes: int) -> List[str]:
    """
    Creates reports by processing grouped records and splitting them based on size.
    @param grouped_records: A dictionary of records grouped by pipeline and cluster.
    @param max_size_bytes: Maximum size in bytes for each message report.
    @return: A list of reports formatted for Teams messaging.
    """
    logger.debug("Creating reports from grouped records.")
    full_message_text = ""
    reports = []

    for pipeline, clusters in grouped_records.items():
        full_message_text = f"<strong>MERGER TMP WORK FOLDER MONITORING</strong>\n\n<strong>Pipeline: {pipeline}</strong>\n\n"
        for cluster, recs in clusters.items():
            tmp_folder_records, other_alerting_records = filter_alerting_records(recs)
            logger.debug(f"Filtered records for pipeline '{pipeline}' and cluster '{cluster}': "
                         f"{len(tmp_folder_records)} tmp folder records, "
                         f"{len(other_alerting_records)} other alerting records.")

            tmp_table, alert_table = create_table(tmp_folder_records), create_table(other_alerting_records)

            message_chunk = create_message_chunk(pipeline, cluster, tmp_table, alert_table)
            full_message_text, reports = handle_message_size(full_message_text, message_chunk, reports,
                                                               max_size_bytes)

    if full_message_text.strip():
        reports.append(full_message_text)
    logger.info(f"Created {len(reports)} reports.")
    return reports


def filter_alerting_records(records: List[Dict[str, str]]) -> Tuple[List[Dict[str, str]], List[Dict[str, str]]]:
    """
    Separates records into tmp folder alerts and other alerts.
    @param records: List of monitoring records.
    @return: A tuple containing lists of tmp folder records and other alerting records.
    """
    logger.debug("Filtering alerting records.")
    tmp_folder_records = [r for r in records if r['alerting_key'] == 'yes' and 'Temporary' in r['alerting_reason']]
    other_alerting_records = [r for r in records if r['alerting_key'] == 'yes' and 'Temporary' not in r['alerting_reason']]
    logger.info(f"Filtered into {len(tmp_folder_records)} tmp folder records and {len(other_alerting_records)} other alerts.")
    return tmp_folder_records, other_alerting_records


def create_table(records: List[Dict[str, str]]) -> str:
    """
    Converts the records into a markdown table, or returns an empty string if no records.
    @param records: List of records to be converted into a table.
    @return: A markdown formatted table as a string or an empty string if no records.
    """
    logger.debug("Creating a markdown table from records.")
    if records:
        table = pd.DataFrame(records).drop(columns=['pipeline', 'cluster', 'alerting_key'], errors='ignore')
        markdown_table = table.to_markdown(index=False, tablefmt="grid")
        logger.info(f"Created table with {len(records)} records.")
        return markdown_table
    logger.info("No records to create a table.")
    return ""


def create_message_chunk(pipeline: str, cluster: str, tmp_table: str, alert_table: str) -> str:
    """
    Constructs a message chunk for a specific pipeline and cluster.
    @param pipeline: The name of the pipeline.
    @param cluster: The name of the cluster.
    @param tmp_table: The markdown table for temporary folder records.
    @param alert_table: The markdown table for alert records.
    @return: A formatted message chunk for the specified pipeline and cluster.
    """
    logger.debug(f"Creating message chunk for pipeline '{pipeline}' and cluster '{cluster}'.")
    return ("--------------\n\n"
            f"**Cluster: {cluster}**\n\n"
            f"**Records Summary for TMP Worker folder**:\n\n{tmp_table}\n\n"
            f"**Records Summary for ERROR Paths**:\n\n{alert_table}\n\n"
            "--------------\n\n" if tmp_table or alert_table else "")


def handle_message_size(full_message_text: str, message_chunk: str, reports: List[str], max_size_bytes: int) -> Tuple[str, List[str]]:
    """
    Handles splitting the message into smaller reports if it exceeds the max size.
    @param full_message_text: The accumulated message text to check size against.
    @param message_chunk: The new chunk of message text to be added.
    @param reports: The list of reports collected so far.
    @param max_size_bytes: Maximum size in bytes for each message report.
    @return: Updated full_message_text and reports list.
    """
    logger.debug("Checking message size for splitting.")
    if sys.getsizeof((full_message_text + message_chunk).encode('utf-8')) > max_size_bytes:
        reports.append(full_message_text)
        logger.info(f"Message size exceeded {max_size_bytes} bytes. Splitting report.")
        full_message_text = ""
    full_message_text += message_chunk
    return full_message_text, reports


def send_reports_to_teams(reports: List[str], workflow_link: str, proxy: Dict[str, str]):
    """
    Sends the generated reports to the Teams channel via webhook.
    @param reports: A list of reports to be sent to Teams.
    @param workflow_link: The webhook URL for sending messages to Teams.
    @param proxy: Proxy settings for the request.
    """
    ca_cert = get_cur_path() + "docker_mount_folder/certs/ca-bundle.crt"
    logger.debug("Sending reports to Teams.")
    for idx, report in enumerate(reports, 1):
        message = {"text": f"<strong>Report {idx}</strong>\n\n--------------\n\n{report}"}
        try:
            response = requests.post(workflow_link, json=message, proxies=proxy)
            logger.info(f"Message successfully sent to Teams: {response.status_code}"
                        if response.status_code == 200 else f"Failed: {response.status_code} - {response.text}")
        except Exception as e:
            logger.error(f"Exception while sending report to Teams: {str(e)}")

