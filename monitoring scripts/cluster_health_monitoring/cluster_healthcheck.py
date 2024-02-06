import json
import os
import platform
import yaml
import base64
import requests
from threading import Thread

# import the config file which present in current directory
from sys import path
path.append(".")

from config import *
from requests.auth import HTTPBasicAuth
import warnings
warnings.filterwarnings('ignore')

class Cloudera_Healthcheck:
    """
    Initialization of Cloudera_Healthcheck
    :param clus_info: cluster information in dict
    """
    def __init__(self, clus_info: dict) -> None:
        self._records = []
        self._data_nodes=[]
        self._test_records = []
        self.livy_record=[]
        self.yarn_record=[]
        self.webhdfs_record=[]
        self.cluster = clus_info['cluster']
        self.host = clus_info['host']
        self.livyoutput=()
        self.yarnoutput=()
        self.webhdfsoutput=()
        self.__get_technical_cred()
        self.__initialize_credentials()
        self.__get_cluster_health()
        self.__get_cluster_services_health()
        temp = self.__get_process_data()
        self.__assign_cluster_health(temp)
        self.__create_cluster_health_record()
        self. __load_json()
        self.__get_hdfs_node_health()
        self._get_reasons()
        self.__get_livy_data()
        self.__get_yarn_data()
        self.__close_session()
        self.__senddata_to_logstash()

    def __initialize_credentials(self) -> None:
        """
            Decoding the username and password which is using for connection
        """
        self._user = str(base64.b64decode(self._cred['user']), "utf-8")
        self._passwd = str(base64.b64decode(self._cred['password']), "utf-8")

    def __get_technical_cred(self) -> None:
        if platform != "win32":
            cred_path = str(os.path.abspath(os.path.join(os.getcwd(), os.pardir))) + "/"
        else:
            cred_path = str(os.path.dirname(os.path.abspath(__file__))) + "\\"
        filepath = cred_path + "credentials.yml"

        with open(filepath, 'r') as file:
            credconnfig = yaml.safe_load(file)
        self._cred = credconnfig['credentials']

    def __close_session(self):
        # Closing the Cloudera API session
        self._session.close()

    def __add_output(self, data: list):
        # Add the all the health summary output into final output list
        for temprecord in data:
            self._records.append(temprecord)

    def __senddata_to_logstash(self):
        """
            Sends the output data to logstash server using REST API
        """

        url = 'http://{0}:{1}'.format(logstash_host,logstash_port)
        headers = {"Content-Type": "application/json","Accept": "application/json"}
        # print(self._records)
        try:
            response = requests.put(url, data = json.dumps(self._records),headers=headers)
            response.raise_for_status()
        except requests.exceptions.HTTPError as err:
            raise SystemExit(err)
        except requests.exceptions.RequestException as err2:
            raise SystemExit(err2)
        return response

    def __get_hdfs_node_health(self):
        # Fetch the HDFS node health status

        url = "https://"+self.host+":"+str(port)+basic_url+"/"+self._clustername+"/services/HDFS/roles"
        header = { "Content-Type":"application/json","Accept":"application/json"}

        try:
            get_content = self._session.get(url,headers=header,allow_redirects=True, verify=False)
        except requests.exceptions.HTTPError as err:
            raise SystemExit(err)
        except requests.exceptions.RequestException as err2:
            raise SystemExit(err2)
        else:
            json_obj = get_content.json()
            # Process the output of hdfs node health summary
            records = self.__process_hdfs_health(json_obj['items'])
            records = self.__process_webhdfs_data(json_obj['items'])
            return records

    def __process_hdfs_health(self, data:list):
        # define required keys & values for cluster node health and append it to a list
        for roles in data:
            if roles['type'] == "DATANODE":
               temp={}
               temp['cluster'] = self.cluster
               temp['node_name'] = roles['name']
               temp['cluster_healthcheck_name'] = "hdfs_node_health"
               roles.pop('name')
               roles.update(temp)
               self._data_nodes.append(roles)
            else:
                pass
        # Add the output list to final list
        data = self.__add_output(self._data_nodes)

    def __load_json(self):
        # loading the json files for livy, yarn and webhdfs alerting
        jsonlist = ['livy.json', 'webhdfs.json', 'yarn.json']
        self.livy_path = None
        self.webhdfs_path = None
        self.yarn_path = None

        for file in jsonlist:
            if platform != "win32":
                path = str(os.path.abspath(os.getcwd())) + "/"
            else:
                path = str(os.path.dirname(__file__)) + "\\"

            filepath = path + file

            if file == 'livy.json':
                self.livy_path = filepath
            elif file == 'webhdfs.json':
                self.webhdfs_path = filepath
            elif file == 'yarn.json':
                self.yarn_path = filepath

    def __process_webhdfs_data(self, data):
        # processing the required data in the required format for server changing alert of webhdfs service
        for obj in data:
            obj['alerting'] = 'no'
            if obj['type'] == "NAMENODE" and obj['haStatus'] == "ACTIVE":
                self.webhdfsoutput = obj['hostRef']['hostname']
                try:
                    with open(self.webhdfs_path,'r') as file:
                        exdata = json.load(file)
                except FileNotFoundError:
                  exdata = {}
                obj['cluster'] = self.cluster
                obj['check'] = "webhdfs_server_changes"
                if exdata[self.cluster] == self.webhdfsoutput:
                    obj['server']=self.webhdfsoutput
                    self.webhdfs_record.append(obj)
                    data = self.__add_output(self.webhdfs_record)
                    print("webhdfs Output is the same, neglecting.")
                    return
                else:
                    if exdata[self.cluster] == "None":
                        obj['alerting'] = 'no'
                    else:
                        obj['alerting'] = 'yes'
                    exdata[self.cluster] = self.webhdfsoutput
                    with open(self.webhdfs_path, 'w') as file:
                        json.dump(exdata, file)
                        print("webhdfs Output written to JSON file with alerting.")
                    obj['server']=self.webhdfsoutput
                    # print(obj['server'])
                    self.webhdfs_record.append(obj)
                    data = self.__add_output(self.webhdfs_record)

    def __get_livy_data(self):
        # Fetch the livy data using REST API
        url ="https://"+self.host+":"+str(port)+basic_url+"/"+self._clustername+"/services/livy/roles"
        header = { "Content-Type":"application/json","Accept":"application/json"}
        try:
            get_content=requests.get(url, headers=header, auth = HTTPBasicAuth(self._user,self._passwd),  allow_redirects=True, verify = False)
        except requests.exceptions.HTTPError as err:
            raise SystemExit(err)
        except requests.exceptions.RequestException as err2:
            raise SystemExit(err2)
        else:
            json_obj = get_content.json()
            records = self.__process_livy_data(json_obj['items'])
            return records

    def __process_livy_data(self, data):
        # processing the required data in the required format for server changing alert of livy service
        for obj in data:
            obj['alerting'] = 'no'
            if obj['type'] == "LIVY_SERVER":
                self.livyoutput = obj['hostRef']['hostname']
                try:
                    with open(self.livy_path,'r') as file:
                        exdata = json.load(file)
                except FileNotFoundError:
                  exdata = {}
                obj['cluster'] = self.cluster
                obj['check'] = "livy_server_changes"
                if exdata[self.cluster] == self.livyoutput:
                    obj['server']=self.livyoutput
                    self.livy_record.append(obj)
                    data = self.__add_output(self.livy_record)
                    print("livy Output is the same, neglecting.")
                    return
                else:
                    if exdata[self.cluster] == "None":
                        obj['alerting'] = 'no'
                    else:
                        obj['alerting'] = 'yes'
                    exdata[self.cluster] = self.livyoutput
                    with open(self.livy_path, 'w') as file:
                        json.dump(exdata, file)
                        print("livy Output written to JSON file.")
                    obj['server']=self.livyoutput
                    self.livy_record.append(obj)
                    data = self.__add_output(self.livy_record)

    def __get_yarn_data(self):
        # Fetch the yarn data using REST API
        url ="https://"+self.host+":"+str(port)+basic_url+"/"+self._clustername+"/services/YARN/roles"
        header = { "Content-Type":"application/json","Accept":"application/json"}
        try:
            get_content=requests.get(url, headers=header, auth = HTTPBasicAuth(self._user,self._passwd),  allow_redirects=True, verify = False)
        except requests.exceptions.HTTPError as err:
            raise SystemExit(err)
        except requests.exceptions.RequestException as err2:
            raise SystemExit(err2)
        else:
            json_obj = get_content.json()
            records = self.__process_yarn_data(json_obj['items'])
            return records

    def __process_yarn_data(self, data):
        # processing the required data in the required format for server changing alert of yarn service
        for obj in data:
            obj['alerting'] = 'no'
            if obj['type'] == "RESOURCEMANAGER":
                self.yarnoutput = obj['hostRef']['hostname']
                try:
                    with open(self.yarn_path,'r') as file:
                        exdata = json.load(file)
                except FileNotFoundError:
                    exdata = {}
                obj['cluster'] = self.cluster
                obj['check'] = "yarn_server_changes"
                if exdata[self.cluster] == self.yarnoutput:
                    obj['server']=self.yarnoutput
                    self.yarn_record.append(obj)
                    data = self.__add_output(self.yarn_record)
                    print("yarn Output is the same, neglecting.")
                    return
                else:
                    if exdata[self.cluster] == "None":
                        obj['alerting'] = 'no'
                    else:
                        obj['alerting'] = 'yes'
                    exdata[self.cluster] = self.yarnoutput
                    with open(self.yarn_path, 'w') as file:
                        json.dump(exdata, file)
                        print("yarn Output written to JSON file with alerting.")
                    obj['server']=self.yarnoutput
                    self.yarn_record.append(obj)
                    data = self.__add_output(self.yarn_record)
                break

    def _get_reasons(self):
        # Fetching the reasons for the hdfs bad health nodes and appending that to final output.
        for record in self._test_records:
            # print(record)
            if (record['healthsummary'] == "BAD" or record['healthsummary'] == "CONCERNING") and record['service_name']=="HDFS":
                list_reasons=[]
                for node in self._data_nodes:
                    if  (node['entityStatus'] == "BAD_HEALTH" or node['entityStatus'] == "CONCERNING_HEALTH"):
                        for each in node['healthChecks']:
                            if each['summary'] == 'BAD'or each['summary'] == 'CONCERNING':
                              temp = "Node: {0} | State: {1} | Reason: {2}\n".format(node['node_name'],each['summary'],each['name'])
                              list_reasons.append(temp)
                    record['failure_reason'] = list_reasons
            else:
                record['failure_reason'] = "NOT_Available"
        self.__add_output(self._test_records)


    def __get_process_data(self):
        # define required keys & values for cluster service data and append it to a list
        data = self._test_records
        self._test_records = []
        for item in data:
            if item['service_name'] in monitor_services:
                if len(item['healthChecks']) == 0:
                    temp = {}
                    templ = []
                    temp['name'] = item['service_name']
                    temp['summary'] = item['healthsummary']
                    templ.append(temp)
                    item['healthChecks'] = templ
                self._test_records.append(item)
            else:
                pass
        return self._test_records

    def __assign_cluster_health(self, temp: list):
        # create cluster health based on five services
        final_status = {}
        status = []
        print(self.cluster)
        for item in temp:
            status.append(item['healthsummary'])
        print(status)
        uni_status = set(status)
        print("Unique set od summary",uni_status)
        if len(uni_status) == 1:
            final_status['overall_status'] = list(uni_status)[0]
        elif len(uni_status) > 1:
            uni_status.remove('GOOD')
            if len(uni_status) == 1 :
                final_status['overall_status'] = list(uni_status)[0]
            else:
                if "BAD" in uni_status:
                    final_status['overall_status'] = "BAD"
        self.final_status = final_status
        print(self.final_status)

    def __create_cluster_health_record(self):
        # Update the cluster health based on five services into the final list
        for rec_data in self._records:
            if rec_data['cluster_healthcheck_name'] == "cluster_health":
                rec_data.update(self.final_status)
                break

    def __get_cluster_health(self):
        # Get cluster health using cloudera rest api and return the final record

        url = "https://"+self.host+":"+str(port)+basic_url
        header = { "Content-Type":"application/json","Accept":"application/json"}

        try:
            with requests.Session() as session:
                session.auth = (self._user,self._passwd)
                get_content = session.get(url,headers=header,allow_redirects=True, verify=False)
                self._session = session
        except requests.exceptions.HTTPError as err:
            raise SystemExit(err)
        except requests.exceptions.RequestException as err2:
            raise SystemExit(err2)
        else:
            json_obj = get_content.json()
            # Process the cluster health data
            record = self.__process_cluster_health(json_obj['items'])
            return record

    def __process_cluster_health(self, output: list):
        """ Process the output of cluster health rest api and create a final record dict """
        self.flag = True
        if len(output) == 1 :
            output = output[0]
            record = {}
            self._clustername = output['name']
            record =  {
                "cluster" : self.cluster,
                "cluster_healthcheck_name" : "cluster_health",
                "cluster_name" : output['name'],
                "cluster_display_name" : output['displayName'],
                "maintenancemode" : output['maintenanceMode'],
                "clusterurl" : output['clusterUrl'],
                "entitystatus" : output['entityStatus']
            }
            self._records.append(record)

        elif len(output) >1:
            for temp in output:
                record = {}
                record =  {
                "cluster" : self.cluster,
                "cluster_healthcheck_name" : "service_health",
                "cluster_name" : temp['clusterRef']['clusterName'],
                "healthChecks" : temp['healthChecks'],
                "service_name"  : temp['name'],
                "service_display_name" : temp['displayName'],
                "maintenancemode" : temp['maintenanceMode'],
                "serviceurl" : temp['serviceUrl'],
                "entitystatus" : temp['entityStatus'],
                "healthsummary"  : temp['healthSummary']
                }
                self._test_records.append(record)
        else:
            self.flag=False
            print("Fetched 0 records for cluster health")

    def __get_cluster_services_health(self):
        # Get cluster health using cloudera rest api and return the final record

        if self.flag:
            url = "https://"+self.host+":"+str(port)+basic_url+"/"+self._clustername+"/services"
            header = { "Content-Type":"application/json","Accept":"application/json"}
            try:
                get_content = self._session.get(url,headers=header,allow_redirects=True, verify=False)
            except requests.exceptions.HTTPError as err:
                raise SystemExit(err)
            except requests.exceptions.RequestException as err2:
                raise SystemExit(err2)
            else:
                json_obj = get_content.json()
                # Process the cluster services health
                records = self.__process_cluster_health(json_obj['items'])
                return records

if __name__ == "__main__":
    """
    Fetch the required informtaion for all the clusters
    Separate threads created for separate cluster
    """

    threads = []

    for cluster_detail in clusters_info:
        process = Thread(target=Cloudera_Healthcheck, args=[cluster_detail])
        process.start()
        threads.append(process)

    for process in threads:
        process.join()
