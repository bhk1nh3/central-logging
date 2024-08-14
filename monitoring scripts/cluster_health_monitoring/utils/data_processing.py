# Created by PRH1NH3 at 8/5/2024 8:08 PM.


def get_failure_reasons(temp_records, data_nodes):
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


def form_json_cluster_health(cluster, json_data):
    return {
        "cluster": cluster,
        "cluster_healthcheck_name": "cluster_health",
        "cluster_name": json_data['name'],
        "cluster_display_name": json_data['displayName'],
        "maintenancemode": json_data['maintenanceMode'],
        "clusterurl": json_data['clusterUrl'],
        "entitystatus": json_data['entityStatus']
    }


def form_json_cluster_services(cluster, json_data):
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
    status = [item['healthsummary'] for item in temp]
    unique_status = set(status)

    if len(unique_status) == 1:
        overall_status = unique_status.pop()
    else:
        unique_status.discard('GOOD')
        overall_status = 'BAD' if 'BAD' in unique_status else unique_status.pop()

    return {'overall_status': overall_status}
