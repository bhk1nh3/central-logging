
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS merger_monitoring
SHELL ["/bin/bash", "-c"]

ARG CONDA_USER
ARG CONDA_PASS

USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
COPY config/pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*

COPY modules/ /merger_monitoring/modules
COPY config/ /merger_monitoring/config
COPY main.py /merger_monitoring/main.py
COPY requirements.txt /merger_monitoring/requirements.txt

RUN pip install --upgrade pip==20.0.2
RUN pip install -i https://${CONDA_USER}:${CONDA_PASS}@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple -r /merger_monitoring/requirements.txt
RUN apt-get update && apt-get -y install cron
COPY config/merger_crontab /etc/cron.d/merger_crontab
RUN chmod 0644 /etc/cron.d/merger_crontab
RUN crontab /etc/cron.d/merger_crontab
CMD ["cron", "-f"]
