"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

from elasticsearch import Elasticsearch

from config import *


class Elk_Query:

    def __init__(self, application_id):
        self._applicationid = application_id
        self.client = Elasticsearch(elk_host, ca_certs=cert, http_auth=(elk_username, elk_password), timeout=100)
        if self._applicationid:
            self.result = self.__get_query_result()

    def __get_query_result(self):
        query = {
            "query": {
                "bool": {
                    "must": [
                        {
                            "match": {
                                "applicationid.keyword": self._applicationid
                            }
                        },
                        {
                            "match": {
                                "validatorjob_status.keyword": "completed"
                            }
                        }
                    ]
                }
            }
        }
        response = self.client.search(index="vasapi_stream", body=query)
        print(self._applicationid)
        result_value = response['hits']['total']['value']
        return result_value


if __name__ == "__main__":
    pass
