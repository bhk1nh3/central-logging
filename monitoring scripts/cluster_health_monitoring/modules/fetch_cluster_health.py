from config.plant_config import *
from utils.data_processing import *
from utils.utils import parse_response


class ClusterHealth:
    def __init__(self, session, cluster):
        self.session = session
        self.cluster = cluster
        self.cluster_name = None
        self.results = True
        self.test_records = []
        self.records = []
        self.data_nodes = []

    def main_func(self):
        self.__fetch_and_process_cluster_health()
        self.__fetch_cluster_services_health()
        self.__process_service_records()
        self.__create_cluster_health_record()
        self.__fetch_and_process_hdfs_node()
        self.__add_output(get_failure_reasons(self.test_records, self.data_nodes))
        return self.records

    def __add_output(self, data: list):
        # Add the all the health summary output into final output list
        for temprecord in data:
            self.records.append(temprecord)

    def __fetch_and_process_cluster_health(self):
        output = self.session.get()
        parsed_output = parse_response(output)

        if len(parsed_output) == 1:
            single_output = parsed_output[0]
            self.cluster_name = single_output['name']
            self.records.append(form_json_cluster_health(self.cluster, single_output))
        else:
            self.results = False

    def __fetch_cluster_services_health(self):
        if self.results:
            data = self.session.get(self.cluster_name + "/services")
            output = parse_response(data)
            if len(output) > 1:
                for temp in output:
                    self.test_records.append(form_json_cluster_services(self.cluster, temp))

    def __process_service_records(self):
        processed_records = []

        for item in self.test_records:
            if item['service_name'] in monitor_services:
                if not item['healthChecks']:
                    item['healthChecks'] = [{'name': item['service_name'], 'summary': item['healthsummary']}]
                processed_records.append(item)

        self.test_records = processed_records

    def __create_cluster_health_record(self):
        # Update the cluster health based on five services into the final list
        for rec_data in self.records:
            if rec_data['cluster_healthcheck_name'] == "cluster_health":
                rec_data.update(assign_cluster_health(self.test_records))
                break

    def __fetch_and_process_hdfs_node(self):
        response = self.session.get(f"{self.cluster_name}/services/HDFS/roles")
        data = parse_response(response)

        self.data_nodes = [
            {**role, 'cluster': self.cluster, 'node_name': role['name'], 'cluster_healthcheck_name': "hdfs_node_health"}
            for role in data if role['type'] == "DATANODE"
        ]

        self.__add_output(self.data_nodes)
