# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS smt_smt_hdfs_monitoring
SHELL ["/bin/bash", "-c"]

ARG CONDA_USER
ARG CONDA_PASS

# creating python3 env inside the container with installation of pip
# Add Kerberos Authentication for the Container
USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
COPY config/pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*


COPY config/ /smt_hdfs_monitoring/config
COPY utils/ /smt_hdfs_monitoring/utils
COPY modules/ /smt_hdfs_monitoring/modules
COPY main.py /smt_hdfs_monitoring/main.py
COPY requirements.txt /smt_hdfs_monitoring/requirements.txt

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2

#installing the python packages which is defined in the requirements from artifactory
RUN pip install -i https://${CONDA_USER}:${CONDA_PASS}@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple -r /smt_hdfs_monitoring/requirements.txt

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY config/hdfs_crontab /etc/cron.d/hdfs_crontab
RUN chmod 0644 /etc/cron.d/hdfs_crontab
RUN crontab /etc/cron.d/hdfs_crontab
CMD ["cron", "-f"]
