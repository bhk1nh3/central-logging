"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
from impala.dbapi import connect
from datetime import datetime
import logging

class ImpalaTimestampFetcher:
    """
    Handles fetching the max timestamp from Impala tables.
    """
    def __init__(self, cluster_info, logger: logging.Logger, send_to_logstash_func):
        self.cluster_info = cluster_info
        self.logger = logger
        self.send_to_logstash_func = send_to_logstash_func # Function to send logs

    def fetch_timestamp(self):
        """
        Connects to Impala and fetches timestamps for all tables.
        """
        all_records = []
        try:
            self.logger.info("Attempting to connect to Impala...")
            conn = connect(
                host=self.cluster_info['host'],
                port=self.cluster_info['port'],
                auth_mechanism='GSSAPI',
                kerberos_service_name='impala',
                use_ssl=True
            )
            self.logger.info("Connection to Impala successful.")
            cursor = conn.cursor()

            for db_info in self.cluster_info['databases']:
                database_name = db_info['name']
                timestamp_field = db_info['timestamp_field']

                if database_name == 'proc_mws':
                    query_template = f"SELECT max(cast({timestamp_field} as timestamp)), now() FROM {{database}}.{{table}}"
                else:
                    query_template = f"SELECT max({timestamp_field}), now() FROM {{database}}.{{table}}"

                for table_name in db_info['tables']:
                    formatted_query = query_template.format(database=database_name, table=table_name)

                    try:
                        # Add REFRESH to ensure the Impala cache is updated.
                        refresh_query = f"REFRESH {database_name}.{table_name}"
                        self.logger.info(f"Refreshing table {database_name}.{table_name}...")
                        cursor.execute(refresh_query)

                        self.logger.info(f"Executing query for {database_name}.{table_name}...")
                        cursor.execute(formatted_query)
                        result = cursor.fetchone()

                        invalidate_query = f"INVALIDATE METADATA {database_name}.{table_name}"
                        self.logger.info(f"Invalidating metadata for {database_name}.{table_name}...")
                        cursor.execute(invalidate_query)

                        self.logger.info(f"Executing query for {database_name}.{table_name}...")
                        cursor.execute(formatted_query)
                        result = cursor.fetchone()

                        max_timestamp = result[0] if result and result[0] else None
                        current_timestamp = result[1] if result and result[1] else None

                        time_diff_minutes = None
                        is_stale = False
                        if isinstance(max_timestamp, datetime) and isinstance(current_timestamp, datetime):
                            time_difference = current_timestamp - max_timestamp
                            time_diff_minutes = time_difference.total_seconds() / 60
                            is_stale = time_diff_minutes > 60

                        record = {
                            'cluster': self.cluster_info['name'],
                            'database': database_name,
                            'table_name': table_name,
                            'max_timestamp': max_timestamp.isoformat() if max_timestamp else None,
                            'current_timestamp': current_timestamp.isoformat() if current_timestamp else None,
                            'time_difference_minutes': time_diff_minutes,
                            'is_stale': is_stale, # Boolean for alert
                            'status': 'success'
                        }
                        self.logger.info(f"Successfully fetched timestamp for {database_name}.{table_name}. Max TS: {max_timestamp}, Now: {current_timestamp}")

                    except Exception as e:
                        error_message = f"Query failed for {database_name}.{table_name}: {e}"
                        self.logger.error(error_message)

                        record = {
                            'cluster': self.cluster_info['name'],
                            'database': database_name,
                            'table_name': table_name,
                            'status': 'failure',
                            'error_message': error_message
                        }
                    finally:
                        all_records.append(record)

            cursor.close()
            conn.close()
            return all_records

        except Exception as e:
            error_message = f"Error connecting to Impala for cluster {self.cluster_info['name']}: {e}"
            self.logger.error(error_message)

            error_record = {
                'cluster': self.cluster_info['name'],
                'status': 'failure',
                'error_message': error_message
            }
            self.send_to_logstash_func(self.logger, [error_record])
            return [error_record]