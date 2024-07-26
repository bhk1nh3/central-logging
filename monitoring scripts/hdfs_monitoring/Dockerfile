
# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS hdfs_monitoring
SHELL ["/bin/bash", "-c"]


# creating python3 env inside the container with installation of pip
USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
COPY pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*


# copying the files from local to container
COPY hdfs_monitoring.py /hdfs_monitoring/hdfs_monitoring.py
COPY dir_path.yml /hdfs_monitoring/dir_path.yml
COPY exclude_paths.yml /hdfs_monitoring/exclude_paths.yml
COPY latency_paths.yml /hdfs_monitoring/latency_paths.yml
COPY credentials.yml /hdfs_monitoring/credentials.yml
COPY requirements.txt /hdfs_monitoring/requirements.txt


# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2

#installing the python packages which is defined in the requirements from artifactory
RUN pip install -i https://anu9rng:AP6eY5xuhS1MqAdy5jedftw3ndQq7MHjXL8Rpb@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple -r /hdfs_monitoring/requirements.txt

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY hdfs_crontab /etc/cron.d/hdfs_crontab
RUN chmod 0644 /etc/cron.d/hdfs_crontab
RUN crontab /etc/cron.d/hdfs_crontab
CMD ["cron", "-f"]
