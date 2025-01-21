# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS groupvalidator_monitoring
SHELL ["/bin/bash", "-c"]

ARG CONDA_USER
ARG CONDA_PASS

# creating python3 env inside the container with installation of pip
USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
COPY group_validator_monitoring_docker/config/pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*

# copying the files from local to container
COPY pyproject.toml /groupvalidator_monitoring/pyproject.toml
COPY version.py /groupvalidator_monitoring/version.py
COPY group_validator_monitoring_docker/modules/ /groupvalidator_monitoring/modules
COPY group_validator_monitoring_docker/config/ /groupvalidator_monitoring/config
COPY group_validator_monitoring_docker/main.py /groupvalidator_monitoring/main.py

# upgarding the pip to version 20.0.2 and installing hatch
RUN pip install --upgrade pip==20.0.2
RUN pip install -i https://${CONDA_USER}:${CONDA_PASS}@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple hatch

# Installing Python packages using pyproject.toml from Artifactory
WORKDIR /groupvalidator_monitoring
RUN pip install -i https://${CONDA_USER}:${CONDA_PASS}@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple .

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY group_validator_monitoring_docker/config/group_crontab /etc/cron.d/group_crontab
RUN chmod 0644 /etc/cron.d/group_crontab
RUN crontab /etc/cron.d/group_crontab
CMD ["cron", "-f"]
