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
COPY krb_conf/* /etc/
COPY config/pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
RUN apt-get update && apt-get -y upgrade
RUN DEBIAN_FRONTEND=noninteractive \
    apt-get install -y build-essential libssl-dev python3-dev krb5-config libkrb5-dev krb5-user python3-gssapi \
    && apt-get clean && rm -rf /var/lib/apt/lists/*


COPY config/ /hdfs_monitoring/config
COPY modules/ /hdfs_monitoring/modules
COPY certs/ /hdfs_monitoring/certs
COPY hdfs_monitoring_main.py /hdfs_monitoring/hdfs_monitoring_main.py
COPY merger_tmp_main.py /hdfs_monitoring/merger_tmp_main.py
COPY dte1nh3.keytab /hdfs_monitoring/dte1nh3.keytab
COPY requirements.txt /hdfs_monitoring/requirements.txt

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2

#installing the python packages which is defined in the requirements from artifactory
RUN pip install -i https://${CONDA_USER}:${CONDA_PASS}@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple -r /hdfs_monitoring/requirements.txt

# Running kinit for Kerberos Authentication
RUN kinit dte1nh3@APAC.BOSCH.COM -k -t /hdfs_monitoring/dte1nh3.keytab

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY config/hdfs_crontab /etc/cron.d/hdfs_crontab
RUN chmod 0644 /etc/cron.d/hdfs_crontab
RUN crontab /etc/cron.d/hdfs_crontab
CMD ["cron", "-f"]
