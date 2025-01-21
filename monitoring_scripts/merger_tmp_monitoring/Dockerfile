# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS merger_tmp_monitoring

ARG CONDA_USER
ARG CONDA_PASS

# creating python3 env inside the container with installation of pip
# Add Kerberos Authentication for the Container
USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
COPY merger_tmp_monitoring/krb_conf/* /etc/
COPY merger_tmp_monitoring/config/pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
RUN apt-get update && apt-get -y upgrade
RUN DEBIAN_FRONTEND=noninteractive \
    apt-get install -y build-essential libssl-dev python3-dev krb5-config libkrb5-dev krb5-user python3-gssapi \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# copying the files from local to container
COPY pyproject.toml /merger_tmp_monitoring/pyproject.toml
COPY version.py /merger_tmp_monitoring/version.py
COPY merger_tmp_monitoring/config/ /merger_tmp_monitoring/config
COPY merger_tmp_monitoring/modules/ /merger_tmp_monitoring/modules
COPY merger_tmp_monitoring/utils/ /merger_tmp_monitoring/utils
COPY merger_tmp_monitoring/main.py /merger_tmp_monitoring/main.py

# upgarding the pip to version 20.0.2 and installing hatch
RUN pip install --upgrade pip==20.0.2
RUN pip install -i https://${CONDA_USER}:${CONDA_PASS}@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple hatch

# Installing Python packages using pyproject.toml from Artifactory
WORKDIR /merger_tmp_monitoring
RUN pip install -i https://${CONDA_USER}:${CONDA_PASS}@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple .

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY merger_tmp_monitoring/config/merger_tmp_crontab /etc/cron.d/merger_tmp_crontab
RUN chmod 0644 /etc/cron.d/merger_tmp_crontab
RUN crontab /etc/cron.d/merger_tmp_crontab
CMD ["cron", "-f"]
