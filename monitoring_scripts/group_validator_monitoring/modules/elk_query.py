"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import logging

from config.config import *
from docker_mount_folder.elasticserach_cred import *
from elasticsearch import Elasticsearch


class ElkQuery:
    """
    ElkQuery class to query Elasticsearch for specific application data.

    This class connects to an Elasticsearch instance and retrieves the total
    number of documents that match a specific `application_id` and have a
    validatorjob_status of "completed".
    """

    def __init__(self, application_id: str):
        """
        Initializes the ElkQuery instance and executes the query if an application ID is provided.
        @param application_id: The ID of the application to search for in Elasticsearch.
        """
        self.logger = logging.getLogger(__name__)
        self.logger.info(f"Starting ElkQuery class initialized - {application_id} applicationID")
        self.application_id = application_id
        self.client = Elasticsearch(
            elastic_search,
            ca_certs=elk_cert,
            basic_auth=(elk_username, elk_password),
            request_timeout=100
        )
        self.result = self._get_query_result() if self.application_id else None

    def _get_query_result(self) -> int:
        """
        Executes an Elasticsearch query and returns the total number of matching documents.
        @return: Total count of hits for the Elasticsearch query.
        """
        query = {
            "bool": {
                "must": [
                    {"match": {"applicationid.keyword": self.application_id}},
                    {"match": {"validatorjob_status.keyword": "completed"}}
                ]
            }
        }
        response = self.client.search(index="vasapi_stream", query=query)
        return response['hits']['total']['value']

