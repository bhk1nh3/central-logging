import json
import sys
import base64
import requests
from threading import Thread
from config import *
from requests.auth import HTTPBasicAuth
import warnings
warnings.filterwarnings('ignore')

def initialize_credentials(user,passwd):
    """
        Decoding the username and password which is using for connecting remote machine
    """
    cred={}
    cred['user'] = base64.b64decode(user).decode('utf-8')
    cred['passwd'] = base64.b64decode(password).decode('utf-8')
    return cred

class Cloudera_Healthcheck:

    def __init__(self,clus_info: dict) -> None:
        self.data_nodes=[]
        self._records =[]
        self._test_records=[]
        self.cluster = clus_info['cluster']
        self.host = clus_info['host']
        self.cred = initialize_credentials(user,password)
        self.__get_cluster_health()
        self.__get_cluster_services_health()
        temp = self.__get_process_data()
        self.__assign_cluster_health(temp)
        self.__create_cluster_health_record()
        self.__get_hdfs_node_health()
        self._get_reasons()
        self.__close_session()
        self.__senddata_to_logstash()

    def __close_session(self):
        self._session.close()

    def __add_output(self,data):
        for temprecord in data:
            self._records.append(temprecord)

    def __senddata_to_logstash(self):
        """
            Sends the output data to logstash server using REST API
        """
        # print(self._records)
        url = 'http://{0}:{1}'.format(logstash_host,logstash_port)
        headers={"Content-Type": "application/json","Accept": "application/json"}
        try:
            response = requests.put(url, data=json.dumps(self._records),headers=headers)
            response.raise_for_status()
        except requests.exceptions.HTTPError as err:
            raise SystemExit(err)
        except requests.exceptions.RequestException as err2:
            raise SystemExit(err2)
        return response

    def __get_hdfs_node_health(self):
        url ="https://"+self.host+":"+str(port)+basic_url+"/"+self._clustername+"/services/HDFS/roles"
        header = { "Content-Type":"application/json","Accept":"application/json"}
        try:

            get_content = self._session.get(url,headers=header,allow_redirects=True, verify = False)
        except requests.exceptions.HTTPError as err:
            raise SystemExit(err)
        except requests.exceptions.RequestException as err2:
            raise SystemExit(err2)
        else:
            json_obj = get_content.json()
            records = self.__process_hdfs_health(json_obj['items'])
            return records

    def __process_hdfs_health(self, data):
        # data_nodes=[]
        for roles in data:
            if roles['type'] == "DATANODE":
                #    print(roles)
                temp={}
                temp['cluster'] = self.cluster
                temp['node_name'] = roles['name']
                temp['cluster_healthcheck_name'] = "hdfs_node_health"
                roles.pop('name')
                roles.update(temp)
                self.data_nodes.append(roles)
        data = self.__add_output(self.data_nodes)

    def _get_reasons(self):
        for record in self._test_records:
            # print(record)
            if (record['healthsummary'] == "BAD" or record['healthsummary'] == "CONCERNING") and record['service_name']=="HDFS":
                list_reasons=[]
                for node in self.data_nodes:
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
        temp=[]
        data =self._test_records
        self._test_records=[]
        for item in data:
            if item['service_name'] in monitor_services:
                if len(item['healthChecks']) == 0:
                    temp={}
                    templ=[]
                    temp['name'] = item['service_name']
                    temp['summary'] = item['healthsummary']
                    templ.append(temp)
                    item['healthChecks'] =templ
                self._test_records.append(item)
        # self._get_reasons()
        return self._test_records
        # print(final)


    def __assign_cluster_health(self,temp):
        final_status ={}
        status=[]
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
            if len(uni_status) ==1 :
                final_status['overall_status'] = list(uni_status)[0]
            else:
                if "BAD" in uni_status:
                    final_status['overall_status'] = "BAD"
        self.final_status = final_status
        print(self.final_status)

    def __create_cluster_health_record(self):
        for rec_data in self._records:
            if rec_data['cluster_healthcheck_name'] =="cluster_health":
                rec_data.update(self.final_status)
                break

    def __get_cluster_health(self):
        """ Get cluster health using cloudera rest api and return the final record """
        url ="https://"+self.host+":"+str(port)+basic_url
        # print(url)

        header = { "Content-Type":"application/json","Accept":"application/json"}
        try:
            with requests.Session() as session:
                session.auth = (self.cred['user'],self.cred['passwd'])
                get_content = session.get(url,headers=header,allow_redirects=True, verify = False)
                self._session =session
        except requests.exceptions.HTTPError as err:
            raise SystemExit(err)
        except requests.exceptions.RequestException as err2:
            raise SystemExit(err2)
        else:
            json_obj = get_content.json()
            # print(json_obj)
            record = self.__process_cluster_health(json_obj['items'])
            # print(record)
            return record

    def __process_cluster_health(self,output: list):
        """ Process the output of cluster health rest api and create a final record dict """
        self.flag=True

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

    def __get_cluster_services_health(self):
        """ Get cluster health using cloudera rest api and return the final record """
        if self.flag:
            url ="https://"+self.host+":"+str(port)+basic_url+"/"+self._clustername+"/services"
            header = { "Content-Type":"application/json","Accept":"application/json"}
            try:
                get_content = self._session.get(url,headers=header,allow_redirects=True, verify = False)
            except requests.exceptions.HTTPError as err:
                raise SystemExit(err)
            except requests.exceptions.RequestException as err2:
                raise SystemExit(err2)
            else:
                json_obj = get_content.json()
                records = self.__process_cluster_health(json_obj['items'])
                return records


if __name__ == "__main__":


    threads = []

    for cluster_detail in clusters_info:
        process = Thread(target=Cloudera_Healthcheck, args=[cluster_detail])
        process.start()
        threads.append(process)

    for process in threads:
        process.join()
