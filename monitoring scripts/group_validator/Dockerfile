FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS groupvalidator_monitoring
SHELL ["/bin/bash", "-c"]

USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
COPY pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*

COPY groupvalidator_monitoring.py /groupvalidator_monitoring/groupvalidator_monitoring.py
COPY config.py /groupvalidator_monitoring/config.py
COPY credentials.yml /groupvalidator_monitoring/credentials.yml
COPY elk_query.py /groupvalidator_monitoring/elk_query.py
COPY BOSCH-CA-DE_pem.cer /groupvalidator_monitoring/BOSCH-CA-DE_pem.cer
COPY requirements.txt /groupvalidator_monitoring/requirements.txt

RUN pip install --upgrade pip==20.0.2
RUN pip install -i https://anu9rng:AP6eY5xuhS1MqAdy5jedftw3ndQq7MHjXL8Rpb@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple -r /groupvalidator_monitoring/requirements.txt
RUN apt-get update && apt-get -y install cron
COPY group_crontab /etc/cron.d/group_crontab
RUN chmod 0644 /etc/cron.d/group_crontab
RUN crontab /etc/cron.d/group_crontab
CMD ["cron", "-f"]
