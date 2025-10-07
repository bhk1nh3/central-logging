 """
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

from __future__ import annotations

import logging
import platform
import time
import warnings
from datetime import timedelta
from types import TracebackType
from typing import Any, List, Optional, Tuple, Type

from hadoophelpers.kerberos import kinit_from_password, tgt_is_valid
from hadoophelpers.sql.impylatools import global_kerberos_config, open_connection
from hadoophelpers.utils import get_impala_hosts
from pandas import DataFrame
from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings

from config.logging_config import logger

warnings.filterwarnings("ignore")


class Kerberos(BaseSettings):
    """Contains Kerberos settings needed to authenticate with Impala."""

    principal: Optional[str] = Field(
        None, description="Kerberos principal for authentication."
    )
    password: Optional[SecretStr] = Field(None, description="Kerberos password.")

    class Config:
        env_prefix = "KRB5_"


class HadoopClient:
    def __init__(self, cluster: str, kerberos=Kerberos()) -> None:
        self.cluster = cluster
        self.kerberos = kerberos
        self.impala_connection: Any | None = None
        self.impala_cursor: Any | None = None
        self.connect_to_impala()

    def __enter__(self) -> HadoopClient:
        """Establish connection using context manager."""
        self.connect_to_impala()
        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> None:
        """Ensure connection is closed on exit."""
        self.close()

    def connect_to_impala(self) -> None:
        """Handles Kerberos authentication and establishes Impala connection."""
        connection_start_time = time.time()
        try:
            impala_hosts = get_impala_hosts(self.cluster)
            logger.info(f"Gathered Impala hosts: {impala_hosts}")

            if platform.system() != "Windows" and self.kerberos.principal:
                self._authenticate_with_kerberos()
            else:
                logger.info(
                    f"Platform: {platform.system()}, Kerberos principal: {self.kerberos.principal}"
                )

            with global_kerberos_config() as krb5_conf:
                self.impala_connection = open_connection(
                    service_name="impala",
                    cluster_name=self.cluster,
                    host_list=impala_hosts,
                    krb5_conf=krb5_conf,
                )
                if self.impala_connection is None:
                    raise RuntimeError("Impala connection is not established")

                self.impala_cursor = self.impala_connection.cursor()

            try:
                current_user_query = "SELECT current_user()"
                df, success, _ = self.execute_query(current_user_query)
                if success and not df.empty:
                    actual_user = df.iloc[0, 0]
                    logger.info(f"Connected to Impala as user: {actual_user}")
                else:
                    logger.warning("Could not determine current user")
            except Exception as e:
                logger.warning(f"Failed to get current user: {e}")

            logger.info("Impala connection successfully established")
            connection_time = time.time() - connection_start_time
            logger.info(
                f"HADOOP_CONNECTION_SUCCESS: connection_time_seconds={connection_time:.2f}"
            )
        except Exception as e:
            logger.exception(f"Failed to connect to Impala: {e}")
            raise

    def _authenticate_with_kerberos(self) -> None:
        """Performs Kerberos authentication."""
        if not self.kerberos.password:
            raise ValueError("Kerberos password is not set")

        kinit_from_password(
            self.kerberos.principal,
            self.kerberos.password.get_secret_value(),
            timedelta(hours=1),
        )

        if not tgt_is_valid(self.kerberos.principal, timedelta(hours=1)):
            kinit_from_password(
                self.kerberos.principal,
                self.kerberos.password.get_secret_value(),
            )
            logger.info("Kerberos authentication completed")

    def table_exists(self, table_name: str) -> bool:
        """Check if a table exists."""
        try:
            check_query = f"DESCRIBE {table_name}"
            df, success, _ = self.execute_query(check_query)
            return success
        except Exception:
            return False

    def execute_query(self, query: str) -> Tuple[DataFrame, bool, List[str]]:
        """Executes a given SQL query on Impala."""
        logger.info(f"Executing query: {query}")

        if not self.impala_cursor:
            raise ConnectionError("Impala connection is not established")

        try:
            self.impala_cursor.execute_async(query)
            self._wait_for_query_execution()

            columns = [col[0] for col in self.impala_cursor.description]
            output = self.impala_cursor.fetchall()
            df = DataFrame.from_records(output, columns=columns)

            logger.info(f"Query returned {len(df)} rows")
            return df, True, columns

        except Exception as e:
            logger.exception(f"Query execution failed: {e}")
            return DataFrame(), False, []

    def execute_non_query(self, query: str) -> bool:
        """Execute query SQL statement (CREATE, INSERT, UPDATE, DELETE)."""

        if not self.impala_cursor:
            raise ConnectionError("Impala connection is not established")

        try:
            self.impala_cursor.execute(query)
            return True

        except Exception as e:
            logger.exception(f"query execution failed: {e}")
            return False

    def create_table(
        self, table_name: str, table_schema: str, comment: str = ""
    ) -> bool:
        """Create a table with the given schema only if it doesn't exist."""
        if self.table_exists(table_name):
            logger.info(f"Table {table_name} already exists, skipping creation")
            return True

        create_table_query = f"""
            CREATE TABLE IF NOT EXISTS {table_name} (
                {table_schema}
            )
            COMMENT '{comment}'
        """
        return self.execute_non_query(create_table_query)

    def insert_dataframe(
        self, table_name: str, dataframe: DataFrame, batch_size: int
    ) -> bool:
        if dataframe.empty:
            logger.warning("DataFrame is empty, no data to insert")
            return True

        insert_start_time = time.time()
        total_rows = len(dataframe)

        try:
            columns = ", ".join(dataframe.columns)
            refresh_query = f"REFRESH {table_name}"
            total_rows = len(dataframe)

            count_query = f"SELECT COUNT(*) as row_count FROM {table_name}"
            initial_df, success, _ = self.execute_query(count_query)
            initial_count = (
                initial_df.iloc[0, 0] if success and not initial_df.empty else 0
            )
            logger.info(f"Initial row count in {table_name}: {initial_count}")

            for start_idx in range(0, total_rows, batch_size):
                end_idx = min(start_idx + batch_size, total_rows)
                batch_df = dataframe.iloc[start_idx:end_idx]
                values_list = []
                for index, row in batch_df.iterrows():
                    values = ", ".join(
                        [
                            f"'{str(value).replace("'", "''")}'"
                            if isinstance(value, str)
                            else str(value)
                            if isinstance(value, (int, float))
                            else f"'{value.strftime('%Y-%m-%d %H:%M:%S.%f')}'"
                            if hasattr(value, "strftime")
                            else "NULL"
                            if dataframe.isna().iloc[
                                index, dataframe.columns.get_loc(col)
                            ]
                            else f"'{str(value)}'"
                            for col, value in zip(dataframe.columns, row)
                        ]
                    )
                    values_list.append(f"({values})")

                values_clause = ", ".join(values_list)
                insert_query = (
                    f"INSERT INTO {table_name} ({columns}) VALUES {values_clause}"
                )
                if not self.execute_non_query(insert_query):
                    logger.error(f"Failed to insert batch {start_idx}-{end_idx}")
                    return False
                logger.info(
                    f"Inserted batch {start_idx}-{end_idx} ({len(batch_df)} rows)"
                )

            self.execute_non_query(refresh_query)
            logger.info(
                f"Successfully inserted all {total_rows} rows into {table_name}"
            )
            final_df, success, _ = self.execute_query(count_query)
            final_count = final_df.iloc[0, 0] if success and not final_df.empty else 0
            rows_inserted = final_count - initial_count

            logger.info(f"Final row count in {table_name}: {final_count}")
            logger.info(f"Actual rows inserted this run: {rows_inserted}")
            logger.info(f"Expected rows to insert: {total_rows}")
            insert_time = time.time() - insert_start_time
            rows_per_second = total_rows / insert_time if insert_time > 0 else 0
            logger.info(
                f"HADOOP_INSERT_SUCCESS: table={table_name}, total_rows={total_rows}, insert_time_seconds={insert_time:.2f}, rows_per_second={rows_per_second:.2f}"
            )
            return True

        except Exception as e:
            logger.exception(f"Error inserting DataFrame data: {e}")
            return False

    def _wait_for_query_execution(self) -> None:
        """Waits for the query to finish or times out after 50 seconds."""
        timeout = 50
        start_time = time.time()
        if self.impala_cursor is None:
            raise RuntimeError("Impala cursor is not initialized")
        while time.time() - start_time < timeout:
            if self.impala_cursor.status() not in ["RUNNING", "PENDING"]:
                break
            time.sleep(1)
        else:
            raise TimeoutError("Query execution timed out")

    def close(self) -> None:
        """Closes the Impala connection properly."""
        if self.impala_cursor:
            self.impala_cursor.close()
        if self.impala_connection:
            self.impala_connection.close()
        logger.info("Closed Impala connection")


def load_sql(filename):
    """Utility function to load SQL from file."""
    with open(filename, "r") as file:
        return file.read()
