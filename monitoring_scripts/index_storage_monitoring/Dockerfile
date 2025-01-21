FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS index_storage_monitoring
SHELL ["/bin/bash", "-c"]

ARG CONDA_USER
ARG CONDA_PASS

# creating python3 env inside the container with installation of pip
USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
COPY index_storage_monitoring_docker/config/pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*

# copying the files from local to container
COPY pyproject.toml /index_storage_monitoring/pyproject.toml
COPY version.py /index_storage_monitoring/version.py
COPY index_storage_monitoring_docker/modules/ /index_storage_monitoring/modules
COPY index_storage_monitoring_docker/config/ /index_storage_monitoring/config
COPY index_storage_monitoring_docker/utils/ /index_storage_monitoring/utils
COPY index_storage_monitoring_docker/main.py /index_storage_monitoring/main.py

# upgarding the pip to version 20.0.2 and installing hatch
RUN pip install --upgrade pip==20.0.2
RUN pip install -i https://${CONDA_USER}:${CONDA_PASS}@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple hatch

# Installing Python packages using pyproject.toml from Artifactory
WORKDIR /index_storage_monitoring
RUN RUN pip install -i https://${CONDA_USER}:${CONDA_PASS}@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple .

RUN apt-get update && apt-get -y install cron
COPY index_storage_monitoring_docker/config/index_crontab /etc/cron.d/index_crontab
RUN chmod 0644 /etc/cron.d/index_crontab
RUN crontab /etc/cron.d/index_crontab
CMD ["cron", "-f"]
