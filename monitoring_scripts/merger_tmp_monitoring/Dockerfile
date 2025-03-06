# Creating Docker Image for contents of merger_tmp_monitoring

# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS merger_tmp_monitoring

# creating python3 env inside the container with installation of pip
# Add Kerberos Authentication for the Container
USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
COPY monitoring_scripts/merger_tmp_monitoring/krb_conf/* /etc/

RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
RUN apt-get update && apt-get -y upgrade
RUN DEBIAN_FRONTEND=noninteractive \
    apt-get install -y build-essential libssl-dev python3-dev krb5-config libkrb5-dev krb5-user python3-gssapi \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# Copying the files from local to container
COPY *.whl /merger_tmp_monitoring/package.whl

COPY ./config/ /merger_tmp_monitoring/config
COPY ./modules/ /merger_tmp_monitoring/modules
COPY ./utils/ /merger_tmp_monitoring/utils
COPY ./main.py /merger_tmp_monitoring/main.py

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
#installing the python packages which is defined in the requirements from artifactory
WORKDIR /merger_tmp_monitoring
RUN pip install package.whl
RUN pip install package.whl[kerberos]

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY ./config/merger_tmp_crontab /etc/cron.d/merger_tmp_crontab.crontab
RUN chmod 0644 /etc/cron.d/merger_tmp_crontab.crontab
RUN crontab /etc/cron.d/merger_tmp_crontab.crontab
CMD ["cron", "-f"]
