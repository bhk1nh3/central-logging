# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS kafka_metrics_monitoring
SHELL ["/bin/bash", "-c"]

ARG CONDA_USER
ARG CONDA_PASS

# creating python3 env inside the container with installation of pip
USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
COPY kafka_metrics_monitoring/config/pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*

# copying the files from local to container
COPY pyproject.toml /kafka_metrics_monitoring/pyproject.toml
COPY version.py /kafka_metrics_monitoring/version.py
COPY kafka_metrics_monitoring/modules/ /kafka_metrics_monitoring/modules
COPY kafka_metrics_monitoring/utils/ /kafka_metrics_monitoring/utils
COPY kafka_metrics_monitoring/config/ /kafka_metrics_monitoring/config
COPY kafka_metrics_monitoring/main.py /kafka_metrics_monitoring/main.py

# upgarding the pip to version 20.0.2 and installing hatch
RUN pip install --upgrade pip==20.0.2
RUN pip install -i https://${CONDA_USER}:${CONDA_PASS}@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple hatch

# Installing Python packages using pyproject.toml from Artifactory
WORKDIR /kafka_metrics_monitoring
RUN pip install -i https://${CONDA_USER}:${CONDA_PASS}@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple .

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY kafka_metrics_monitoring/config/kafka_crontab /etc/cron.d/kafka_crontab
RUN chmod 0644 /etc/cron.d/kafka_crontab
RUN crontab /etc/cron.d/kafka_crontab
CMD ["cron", "-f"]
