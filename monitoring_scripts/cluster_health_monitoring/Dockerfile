
# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS monitoring-scripts
SHELL ["/bin/bash", "-c"]

ARG CONDA_USER
ARG CONDA_PASS

# Creating python3 environment inside the container with installation of pip
USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
COPY cluster_health_monitoring_docker/config/pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*

# Copying the files from local to container
COPY pyproject.toml /cluster_monitoring/pyproject.toml
COPY version.py /cluster_monitoring/version.py
COPY cluster_health_monitoring_docker/config/ /cluster_monitoring/config
COPY cluster_health_monitoring_docker/modules/ /cluster_monitoring/modules
COPY cluster_health_monitoring_docker/utils/ /cluster_monitoring/utils
COPY cluster_health_monitoring_docker/main.py /cluster_monitoring/main.py

# Upgrading pip to version 20.0.2 and installing hatch
RUN pip install --upgrade pip==20.0.2
RUN pip install -i https://${CONDA_USER}:${CONDA_PASS}@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple hatch

# Installing Python packages using pyproject.toml from Artifactory
WORKDIR /cluster_monitoring
RUN pip install -i https://${CONDA_USER}:${CONDA_PASS}@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple .

# Creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY cluster_health_monitoring_docker/config/cluster_crontab /etc/cron.d/cluster_crontab
RUN chmod 0644 /etc/cron.d/cluster_crontab
RUN crontab /etc/cron.d/cluster_crontab
CMD ["cron", "-f"]
