# Stage 1: Build stage
# Pull a suitable base image with Python and necessary tools.
# Note: This image may not have 'impala-shell' installed by default.
# You would need to add steps to install it from your company's internal repository.
FROM python:3.10.13-slim AS impala_app
SHELL ["/bin/bash", "-c"]

# Set user to root for package installation
USER root

# Install system dependencies
# These packages are required for Python, Git, and network tools.
RUN DEBIAN_FRONTEND=noninteractive apt-get update && \
    apt-get -y upgrade && \
    apt-get install -y --no-install-recommends \
    curl git git-lfs python3-pip python3-venv \
    wget vim rsync tzdata cron \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# Install Kerberos dependencies for secure Impala connections
# krb5-user: provides tools like 'kinit' and 'klist'.
# libsasl2-modules-gssapi-mit: provides GSSAPI support for SASL, required by Impala.
RUN DEBIAN_FRONTEND=noninteractive apt-get update && \
    apt-get install -y --no-install-recommends \
    krb5-user libsasl2-modules-gssapi-mit krb5-config \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# Create a dedicated directory for the application
RUN mkdir -p /iceberg_table_latency

# Set timezone to Europe/Berlin as specified in previous logs
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime

# Copy Kerberos configuration file
# The 'krb5.conf' file contains information about your Kerberos realm and KDCs.
# Ensure you have this file in your local './config/' directory.
COPY ./config/krb5.conf /etc/krb5.conf

# Copy the Impala shell executable (if it's not in the base image)
# If you have a binary for impala-shell, copy it and make it executable.
# Example: COPY ./path/to/impala-shell /usr/bin/impala-shell
# RUN chmod +x /usr/bin/impala-shell

# Copy Python application files
# The *.whl is a Python package (a wheel file), modules, config, and the main script.
COPY *.whl /iceberg_table_latency/
COPY ./config/ /iceberg_table_latency/config
COPY ./modules/ /iceberg_table_latency/modules
COPY ./main.py /iceberg_table_latency/main.py

# Set the working directory
WORKDIR /iceberg_table_latency

# Upgrade pip and install the application wheel
RUN python3 -m pip install --upgrade pip==20.0.2
RUN python3 -m pip install *.whl
RUN python3 -m pip install impala
RUN python3 -m pip install impyla
RUN python3 -m pip install pykerberos
RUN python3 pip install git+https://github.com/cloudera/impyla.git

# Setup cron job to run the script on a schedule
# This file defines the schedule (e.g., '@hourly' or '*/5 * * * *').
# Ensure you have a 'iceberg_table_crontab' file in your local './config/' directory.
COPY ./config/iceberg_table_crontab /etc/cron.d/iceberg_table_crontab.crontab
RUN chmod 0644 /etc/cron.d/iceberg_table_crontab.crontab
RUN crontab /etc/cron.d/iceberg_table_crontab.crontab

# Command to start the cron service in the foreground
CMD ["cron", "-f"]