
# Creating Docker Image for contents of cluster_health_monitoring

# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS cluster_health_monitoring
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
COPY dist/*.whl /cluster_health_monitoring/

COPY ./config/ /cluster_health_monitoring/config
COPY ./modules/ /cluster_health_monitoring/modules
COPY ./utils/ /cluster_healath_monitoring/utils
COPY ./main.py /cluster_health_monitoring/main.py

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
#installing the python packages which is defined in the requirements from artifactory
WORKDIR /cluster_health_monitoring
RUN pip install *.whl

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY ./config/cluster_crontab /etc/cron.d/cluster_crontab.crontab
RUN chmod 0644 /etc/cron.d/cluster_crontab.crontab
RUN crontab /etc/cron.d/cluster_crontab.crontab
CMD ["cron", "-f"]
