
# Creating Docker Image for contents of hdfs_monitoring_webhdfs


# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS hdfs_monitoring_webhdfs
SHELL ["/bin/bash", "-c"]

# creating python3 env inside the container with installation of pip
# Add Kerberos Authentication for the Container
USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
COPY ./krb_conf/* /etc/

RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
RUN apt-get update && apt-get -y upgrade
RUN DEBIAN_FRONTEND=noninteractive \
    apt-get install -y build-essential libssl-dev python3-dev krb5-config libkrb5-dev krb5-user python3-gssapi \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# Copying the files from local to container
COPY *.whl /hdfs_monitoring_webhdfs/

COPY ./config/ /hdfs_monitoring_webhdfs/config
COPY ./modules/ /hdfs_monitoring_webhdfs/modules
COPY ./main.py /hdfs_monitoring_webhdfs/main.py

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
#installing the python packages which is defined in the requirements from artifactory
WORKDIR /hdfs_monitoring_webhdfs
RUN pip install *.whl
RUN pip install requests-kerberos==0.14.0

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY ./config/hdfs_crontab /etc/cron.d/hdfs_crontab.crontab
RUN chmod 0644 /etc/cron.d/hdfs_crontab.crontab
RUN crontab /etc/cron.d/hdfs_crontab.crontab
CMD ["cron", "-f"]