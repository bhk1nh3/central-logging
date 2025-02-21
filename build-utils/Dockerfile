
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

COPY monitoring_scripts/cluster_health_monitoring/config/ /cluster_health_monitoring/config
COPY monitoring_scripts/cluster_health_monitoring/modules/ /cluster_health_monitoring/modules
COPY monitoring_scripts/cluster_health_monitoring/utils/ /cluster_health_monitoring/utils
COPY monitoring_scripts/cluster_health_monitoring/main.py /cluster_health_monitoring/main.py

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
#installing the python packages which is defined in the requirements from artifactory
WORKDIR /cluster_health_monitoring
RUN pip install *.whl

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY monitoring_scripts/cluster_health_monitoring/config/cluster_crontab /etc/cron.d/cluster_crontab.crontab
RUN chmod 0644 /etc/cron.d/cluster_crontab.crontab
RUN crontab /etc/cron.d/cluster_crontab.crontab
CMD ["cron", "-f"]


# Creating Docker Image for contents of group_validator_monitoring

# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS groupvalidator_monitoring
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

# copying the files from local to container
COPY monitoring_scripts/group_validator_monitoring/modules/ /group_validator_monitoring/modules
COPY monitoring_scripts/group_validator_monitoring/config/ /group_validator_monitoring/config
COPY monitoring_scripts/group_validator_monitoring/main.py /group_validator_monitoring/main.py

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
#installing the python packages which is defined in the requirements from artifactory
WORKDIR /group_validator_monitoring
RUN pip install *.whl

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY monitoring_scripts/group_validator_monitoring/config/group_crontab  /etc/cron.d/group_crontab.crontab
RUN chmod 0644 /etc/cron.d/group_crontab.crontab
RUN crontab /etc/cron.d/group_crontab.crontab
CMD ["cron", "-f"]


# Creating Docker Image for contents of hdfs_monitoring_webhdfs


# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS hdfs_monitoring_webhdfs
SHELL ["/bin/bash", "-c"]

# creating python3 env inside the container with installation of pip
# Add Kerberos Authentication for the Container
USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
COPY monitoring_scripts/hdfs_monitoring_webhdfs/krb_conf/* /etc/

RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
RUN apt-get update && apt-get -y upgrade
RUN DEBIAN_FRONTEND=noninteractive \
    apt-get install -y build-essential libssl-dev python3-dev krb5-config libkrb5-dev krb5-user python3-gssapi \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# Copying the files from local to container
COPY dist/*.whl /hdfs_monitoring_webhdfs/

COPY monitoring_scripts/hdfs_monitoring_webhdfs/config/ /hdfs_monitoring_webhdfs/config
COPY monitoring_scripts/hdfs_monitoring_webhdfs/modules/ /hdfs_monitoring_webhdfs/modules
COPY monitoring_scripts/hdfs_monitoring_webhdfs/amain.py /hdfs_monitoring_webhdfs/main.py

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
#installing the python packages which is defined in the requirements from artifactory
WORKDIR /hdfs_monitoring_webhdfs
RUN pip install *.whl

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY monitoring_scripts/hdfs_monitoring_webhdfs/config/hdfs_crontab /etc/cron.d/hdfs_crontab
RUN chmod 0644 /etc/cron.d/hdfs_crontab
RUN crontab /etc/cron.d/hdfs_crontab
CMD ["cron", "-f"]


# Creating Docker Image for contents of index_storage_monitoring


# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS index_storage_monitoring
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
COPY dist/*.whl /index_storage_monitoring/

# copying the files from local to container
COPY monitoring_scripts/index_storage_monitoring/modules/ /index_storage_monitoring/modules
COPY monitoring_scripts/index_storage_monitoring/config/ /index_storage_monitoring/config
COPY monitoring_scripts/index_storage_monitoring/utils/ /index_storage_monitoring/utils
COPY monitoring_scripts/index_storage_monitoring/main.py /index_storage_monitoring/main.py

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
#installing the python packages which is defined in the requirements from artifactory
WORKDIR /index_storage_monitoring
RUN pip install *.whl

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY monitoring_scripts/index_storage_monitoring/config/index_crontab /etc/cron.d/index_crontab
RUN chmod 0644 /etc/cron.d/index_crontab
RUN crontab /etc/cron.d/index_crontab
CMD ["cron", "-f"]

# Creating Docker Image for contents of merger_tmp_monitoring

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
COPY dist/*.whl /kafka_metrics_monitoring/


COPY monitoring_scripts/kafka_metrics_monitoring/modules/ /kafka_metrics_monitoring/modules
COPY monitoring_scripts/kafka_metrics_monitoring/utils/ /kafka_metrics_monitoring/utils
COPY monitoring_scripts/kafka_metrics_monitoring/config/ /kafka_metrics_monitoring/config
COPY monitoring_scripts/kafka_metrics_monitoring/main.py /kafka_metrics_monitoring/main.py

# upgarding the pip to version 20.0.2 and installing hatch
RUN pip install --upgrade pip==20.0.2
# Installing Python packages using pyproject.toml from Artifactory
WORKDIR /kafka_metrics_monitoring
RUN pip install *.whl

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY monitoring_scripts/kafka_metrics_monitoring/config/kafka_crontab /etc/cron.d/kafka_crontab
RUN chmod 0644 /etc/cron.d/kafka_crontab
RUN crontab /etc/cron.d/kafka_crontab
CMD ["cron", "-f"]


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
COPY dist/*.whl /cluster_health_monitoring/

COPY monitoring_scripts/merger_tmp_monitoring/config/ /merger_tmp_monitoring/config
COPY monitoring_scripts/merger_tmp_monitoring/modules/ /merger_tmp_monitoring/modules
COPY monitoring_scripts/merger_tmp_monitoring/utils/ /merger_tmp_monitoring/utils
COPY monitoring_scripts/merger_tmp_monitoring/main.py /merger_tmp_monitoring/main.py

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
#installing the python packages which is defined in the requirements from artifactory
WORKDIR /merger_tmp_monitoring
RUN pip install *.whl

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY monitoring_scripts/merger_tmp_monitoring/config/merger_tmp_crontab /etc/cron.d/merger_tmp_crontab
RUN chmod 0644 /etc/cron.d/merger_tmp_crontab
RUN crontab /etc/cron.d/merger_tmp_crontab
CMD ["cron", "-f"]

# Creating Docker Image for contents of smt_hdfs_monitoring

# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS smt_hdfs_monitoring
SHELL ["/bin/bash", "-c"]

# creating python3 env inside the container with installation of pip
# Add Kerberos Authentication for the Container
USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*

RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*

# Copying the files from local to container
COPY dist/*.whl /smt_hdfs_monitoring/

COPY monitoring_scripts/smt_hdfs_monitoring/config/ /smt_hdfs_monitoring/config
COPY monitoring_scripts/smt_hdfs_monitoring/utils/ /smt_hdfs_monitoring/utils
COPY monitoring_scripts/smt_hdfs_monitoring/modules/ /smt_hdfs_monitoring/modules
COPY monitoring_scripts/smt_hdfs_monitoring/main.py /smt_hdfs_monitoring/main.py

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
#installing the python packages which is defined in the requirements from artifactory
WORKDIR /smt_hdfs_monitoring
RUN pip install *.whl

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY monitoring_scripts/smt_hdfs_monitoring/config/hdfs_crontab /etc/cron.d/hdfs_crontab
RUN chmod 0644 /etc/cron.d/hdfs_crontab
RUN crontab /etc/cron.d/hdfs_crontab
CMD ["cron", "-f"]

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
COPY dist/*.whl /smt_merger_monitoring/

COPY monitoring_scripts/smt_merger_monitoring/modules/ /smt_merger_monitoring/modules
COPY monitoring_scripts/smt_merger_monitoring/config/ /smt_merger_monitoring/config
COPY monitoring_scripts/smt_merger_monitoring/main.py /smt_merger_monitoring/main.py

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
#installing the python packages which is defined in the requirements from artifactory
WORKDIR /smt_merger_monitoring
RUN pip install *.whl

RUN apt-get update && apt-get -y install cron
COPY monitoring_scripts/smt_merger_monitoring/config/merger_crontab /etc/cron.d/merger_crontab
RUN chmod 0644 /etc/cron.d/merger_crontab
RUN crontab /etc/cron.d/merger_crontab
CMD ["cron", "-f"]

# Creating Docker Image for contents of tableau_monitoring


# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS tableau_monitoring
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
COPY dist/*.whl /tableau_monitoring/

# copying the files from local to container
COPY monitoring_scripts/tableau_monitoring/config/ /tableau_monitoring/config
COPY monitoring_scripts/tableau_monitoring/modules/ /tableau_monitoring/modules
COPY monitoring_scripts/tableau_monitoring/utils/ /tableau_monitoring/utils
COPY monitoring_scripts/tableau_monitoring/main.py /tableau_monitoring/main.py

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
#installing the python packages which is defined in the requirements from artifactory
WORKDIR /tableau_monitoring
RUN pip install *.whl


#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY monitoring_scripts/tableau_monitoring/config/tableau_crontab /etc/cron.d/tableau_crontab
RUN chmod 0644 /etc/cron.d/tableau_crontab
RUN crontab /etc/cron.d/tableau_crontab
CMD ["cron", "-f"]