
# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS monitoring-scripts
SHELL ["/bin/bash", "-c"]

# creating python3 env inside the container with installation of pip
# Add Kerberos Authentication for the Container
USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
COPY krb_conf/* /etc/
COPY pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y build-essential libssl-dev \
&& apt-get install -y python3-dev krb5-config libkrb5-dev krb5-user python3-gssapi


# copying the files from local to container
COPY Bosch-CA-bundle.cert.pem /hdfs_monitoring/Bosch-CA-bundle.cert.pem
COPY cluster_functions.py /hdfs_monitoring/cluster_functions.py
COPY dte1nh3.keytab /hdfs_monitoring/dte1nh3.keytab
COPY hdfs_monitoring.py /hdfs_monitoring/hdfs_monitoring.py
COPY krb_functions.py /hdfs_monitoring/krb_functions.py
COPY variable_files/cluster_variables.yaml /hdfs_monitoring/variable_files/cluster_variables.yaml
COPY variable_files/exclude_paths.yaml /hdfs_monitoring/variable_files/exclude_paths.yaml
COPY variable_files/hdfs_paths.yaml /hdfs_monitoring/variable_files/hdfs_paths.yaml
COPY variable_files/latency_paths.yaml /hdfs_monitoring/variable_files/latency_paths.yaml
COPY requirements.txt  /hdfs_monitoring/requirements.txt
COPY run.sh /hdfs_monitoring/run.sh

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2

#installing the python packages which is defined in the requirements from artifactory
RUN pip install -i https://anu9rng:AP6eY5xuhS1MqAdy5jedftw3ndQq7MHjXL8Rpb@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple -r /hdfs_monitoring/requirements.txt

# Running kinit for Kerberos Authentication
RUN kinit dte1nh3@APAC.BOSCH.COM -k -t /hdfs_monitoring/dte1nh3.keytab

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY hdfs_crontab /etc/cron.d/hdfs_crontab
RUN chmod 0644 /etc/cron.d/hdfs_crontab
RUN crontab /etc/cron.d/hdfs_crontab
CMD ["cron", "-f"]
