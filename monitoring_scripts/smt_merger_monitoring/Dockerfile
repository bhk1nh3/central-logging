# Creating Docker Image for contents of smt_merger_monitoring

# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS smt_merger_monitoring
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

# copying the files from local to container
COPY *.whl /smt_merger_monitoring/

COPY ./modules/ /smt_merger_monitoring/modules
COPY ./config/ /smt_merger_monitoring/config
COPY ./main.py /smt_merger_monitoring/main.py

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
#installing the python packages which is defined in the requirements from artifactory
WORKDIR /smt_merger_monitoring
RUN pip install *.whl

RUN apt-get update && apt-get -y install cron
COPY ./config/merger_crontab /etc/cron.d/merger_crontab.crontab
RUN chmod 0644 /etc/cron.d/merger_crontab.crontab
RUN crontab /etc/cron.d/merger_crontab.crontab
CMD ["cron", "-f"]
