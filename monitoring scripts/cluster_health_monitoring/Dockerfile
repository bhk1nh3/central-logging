
# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS monitoring-scripts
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
COPY cluster_healthcheck.py /cluster_monitoring/cluster_healthcheck.py
COPY config.py /cluster_monitoring/config.py
COPY credentials.yml /cluster_monitoring/credentials.yml
COPY livy.json /cluster_monitoring/livy.json
COPY webhdfs.json /cluster_monitoring/webhdfs.json
COPY yarn.json /cluster_monitoring/yarn.json
COPY requirements.txt /cluster_monitoring/requirements.txt

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2

#installing the python packages which is defined in the requirements from artifactory
RUN pip install -i https://anu9rng:AP6eY5xuhS1MqAdy5jedftw3ndQq7MHjXL8Rpb@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple -r /cluster_monitoring/requirements.txt

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY cluster_crontab /etc/cron.d/cluster_crontab
RUN chmod 0644 /etc/cron.d/cluster_crontab
RUN crontab /etc/cron.d/cluster_crontab
CMD ["cron", "-f"]
