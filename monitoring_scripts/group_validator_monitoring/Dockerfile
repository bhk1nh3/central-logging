# Creating Docker Image for contents of group_validator_monitoring

# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS group_validator_monitoring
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
COPY dist/*.whl /group_validator_monitoring/

# copying the files from local to containear
COPY ./modules/ /group_validator_monitoring/modules
COPY ./config/ /group_validator_monitoring/config
COPY ./main.py /group_validator_monitoring/main.py

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
#installing the python packages which is defined in the requirements from artifactory
WORKDIR /group_validator_monitoring
RUN pip install *.whl

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY ./config/group_crontab  /etc/cron.d/group_crontab.crontab
RUN chmod 0644 /etc/cron.d/group_crontab.crontab
RUN crontab /etc/cron.d/group_crontab.crontab
CMD ["cron", "-f"]


