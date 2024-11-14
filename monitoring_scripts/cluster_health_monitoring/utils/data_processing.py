"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""


def get_failure_reasons(temp_records: list, data_nodes: list) -> list:
    """
     Analyzes service health records and generates failure reasons for specific conditions.

    This function checks if the health summary of each service record indicates a bad or
    concerning state, specifically for the HDFS service. It then compiles a list of failure
    reasons based on the health checks of data nodes.

    @param temp_records: A list of service health records, each containing information
                             about the service's health summary.
    @param data_nodes: A list of data nodes, each containing information about health
                           checks and statuses.
    @return: The updated list of service records with an added 'failure_reason' field.
    """
    for record in temp_records:
        if record['healthsummary'] in {"BAD", "CONCERNING"} and record['service_name'] == "HDFS":
            list_reasons = [
                "Node: {0} | State: {1} | Reason: {2}\n".format(node['node_name'], each['summary'], each['name'])
                for node in data_nodes if node['entityStatus'] in {"BAD_HEALTH", "CONCERNING_HEALTH"}
                for each in node['healthChecks'] if each['summary'] in {"BAD", "CONCERNING"}
            ]
            record['failure_reason'] = list_reasons
        else:
            record['failure_reason'] = "NOT_Available"
    return temp_records


def form_json_cluster_health(cluster: str, json_data: dict) -> dict:
    """
    Formats cluster health data into a JSON-like dictionary.

    This function converts the raw cluster health data into a structured dictionary suitable
    for further processing or output.

    @param cluster: The name of the cluster.
    @param json_data: The raw cluster health data as returned from the API.
    @return: A dictionary containing formatted cluster health information
    """
    return {
        "cluster": cluster,
        "cluster_healthcheck_name": "cluster_health",
        "cluster_name": json_data['name'],
        "cluster_display_name": json_data['displayName'],
        "maintenancemode": json_data['maintenanceMode'],
        "clusterurl": json_data['clusterUrl'],
        "entitystatus": json_data['entityStatus']
    }


def form_json_cluster_services(cluster: str, json_data: dict) -> dict:
    """
    Formats service health data into a JSON-like dictionary.

    This function converts the raw service health data into a structured dictionary suitable
    for further processing or output.

    @param cluster: The name of the cluster.
    @param json_data: The raw service health data as returned from the API.
    @return: A dictionary containing formatted service health information.
    """
    return {
        "cluster": cluster,
        "cluster_healthcheck_name": "service_health",
        "cluster_name": json_data['clusterRef']['clusterName'],
        "healthChecks": json_data['healthChecks'],
        "service_name": json_data['name'],
        "service_display_name": json_data['displayName'],
        "maintenancemode": json_data['maintenanceMode'],
        "serviceurl": json_data['serviceUrl'],
        "entitystatus": json_data['entityStatus'],
        "healthsummary": json_data['healthSummary']
    }


def assign_cluster_health(temp: list) -> dict:
    """
    Determines the overall health status of the cluster based on service health summaries.

    This function evaluates the health summary of services and assigns an overall status to
    the cluster. It considers various statuses and determines the most appropriate overall
    status.
    @param temp: A list of service health records, each containing a 'healthsummary' field.
    @return: A dictionary containing the overall health status of the cluster.
    """
    status = [item['healthsummary'] for item in temp]
    unique_status = set(status)

    if len(unique_status) == 1:
        overall_status = unique_status.pop()
    else:
        unique_status.discard('GOOD')
        overall_status = 'BAD' if 'BAD' in unique_status else unique_status.pop()

    return {'overall_status': overall_status}
