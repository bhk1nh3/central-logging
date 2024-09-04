
# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS merger_monitoring
SHELL ["/bin/bash", "-c"]

# creating python3 env inside the container with installation of pip
USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
COPY config/pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*


# copying the files from local to container
COPY spark_merger_logs.py /merger_monitoring/spark_merger_logs.py
COPY config/merger_input.yml /merger_monitoring/merger_input.yml
COPY config/credentials.yml /merger_monitoring/credentials.yml
COPY requirements.txt /merger_monitoring/requirements.txt

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2

#installing the python packages which is defined in the requirements from artifactory
RUN pip install -i https://${CONDA_USER}:${CONDA_PASS}@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple -r /merger_monitoring/requirements.txt

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY merger_crontab /etc/cron.d/merger_crontab
RUN chmod 0644 /etc/cron.d/merger_crontab
RUN crontab /etc/cron.d/merger_crontab
CMD ["cron", "-f"]
