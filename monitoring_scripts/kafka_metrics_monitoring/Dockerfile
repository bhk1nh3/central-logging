
# Creating Docker Image for contents of kafka_metrics_monitoring

# Pulling the image from the BCR Registry
# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS kafka_metrics_monitoring
SHELL ["/bin/bash", "-c"]

# creating python3 env inside the container with installation of pip
USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*

RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*

# Copying the files from local to container
COPY *.whl /kafka_metrics_monitoring/package.whl


COPY ./modules/ /kafka_metrics_monitoring/modules
COPY ./utils/ /kafka_metrics_monitoring/utils
COPY ./config/ /kafka_metrics_monitoring/config
COPY ./main.py /kafka_metrics_monitoring/main.py

# upgarding the pip to version 20.0.2 and installing hatch
RUN pip install --upgrade pip==20.0.2
# Installing Python packages using pyproject.toml from Artifactory
WORKDIR /kafka_metrics_monitoring
RUN pip install package.whl

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY ./config/kafka_crontab /etc/cron.d/kafka_crontab.crontab
RUN chmod 0644 /etc/cron.d/kafka_crontab.crontab
RUN crontab /etc/cron.d/kafka_crontab.crontab
CMD ["cron", "-f"]
