# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS monitoring-scripts
SHELL ["/bin/bash", "-c"]

ARG CONDA_USER
ARG CONDA_PASS

# creating python3 env inside the container with installation of pip
# Add Kerberos Authentication for the Container
USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
COPY hdfs_monitoring_webhdfs/krb_conf/* /etc/
COPY hdfs_monitoring_webhdfs/config/pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
RUN apt-get update && apt-get -y upgrade
RUN DEBIAN_FRONTEND=noninteractive \
    apt-get install -y build-essential libssl-dev python3-dev krb5-config libkrb5-dev krb5-user python3-gssapi \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# copying the files from local to container
COPY pyproject.toml /hdfs_monitoring_webhdfs/pyproject.toml
COPY version.py /hdfs_monitoring_webhdfs/version.py
COPY hdfs_monitoring_webhdfs/config/ /hdfs_monitoring_webhdfs/config
COPY hdfs_monitoring_webhdfs/modules/ /hdfs_monitoring_webhdfs/modules
COPY hdfs_monitoring_webhdfs/main.py /hdfs_monitoring_webhdfs/main.py

# upgarding the pip to version 20.0.2 and installing hatch
RUN pip install --upgrade pip==20.0.2

RUN pip install -i https://${CONDA_USER}:${CONDA_PASS}@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple hatch

# Installing Python packages using pyproject.toml from Artifactory
WORKDIR /hdfs_monitoring_webhdfs
RUN pip install -i https://${CONDA_USER}:${CONDA_PASS}@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple  ".[kerberos]"

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY hdfs_monitoring_webhdfs/config/hdfs_crontab /etc/cron.d/hdfs_crontab
RUN chmod 0644 /etc/cron.d/hdfs_crontab
RUN crontab /etc/cron.d/hdfs_crontab
CMD ["cron", "-f"]
