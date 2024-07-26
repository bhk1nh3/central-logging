
# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS etl_script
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
COPY applicationids.json /etl_script/applicationids.json
COPY elastic_hadoop_etl.py /etl_script/elastic_hadoop_etl.py
COPY none_apps.json /etl_script/none_apps.json
COPY spark_input.yml /etl_script/spark_input.yml
COPY etl_crontab /etl_script/etl_crontab
COPY credentials.yml /etl_script/credentials.yml
COPY requirements.txt  /etl_script/requirements.txt

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2

#installing the python packages which is defined in the requirements from artifactory
RUN pip install -i https://anu9rng:AP6eY5xuhS1MqAdy5jedftw3ndQq7MHjXL8Rpb@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple -r /etl_script/requirements.txt

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY etl_crontab /etc/cron.d/etl_crontab
RUN chmod 0644 /etc/cron.d/etl_crontab
RUN crontab /etc/cron.d/etl_crontab
CMD ["cron", "-f"]
