
# Creating Docker Image for contents of cluster_health_monitoring

# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS cluster_health_monitoring
SHELL ["/bin/bash", "-c"]

# creating python3 env inside the container with installation of pip
USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
COPY cluster_health_monitoring/config/pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*

# Copying the files from local to container
COPY pyproject.toml /cluster_monitoring/pyproject.toml
COPY version.py /cluster_monitoring/version.py

COPY cluster_health_monitoring/config/ /cluster_monitoring/config
COPY cluster_health_monitoring/modules/ /cluster_monitoring/modules
COPY cluster_health_monitoring/utils/ /cluster_monitoring/utils
COPY cluster_health_monitoring/main.py /cluster_monitoring/main.py
COPY cluster_health_monitoring/requirements.txt /cluster_monitoring/requirements.txt

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
# installing hatch for build system
RUN pip install hatch
#installing the python packages which is defined in the requirements from artifactory
RUN pip install .

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY cluster_health_monitoring/config/cluster_crontab /etc/cron.d/cluster_crontab
RUN chmod 0644 /etc/cron.d/cluster_crontab
RUN crontab /etc/cron.d/cluster_crontab
CMD ["cron", "-f"]


# Creating Docker Image for contents of group_validator

# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS groupvalidator_monitoring
SHELL ["/bin/bash", "-c"]

# creating python3 env inside the container with installation of pip
USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
COPY group_validatorconfig/pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*

# Copying the files from local to container
COPY pyproject.toml /cluster_monitoring/pyproject.toml
COPY version.py /cluster_monitoring/version.py

# copying the files from local to container
COPY group_validator/modules/ /groupvalidator_monitoring/modules
COPY group_validator/config/ /groupvalidator_monitoring/config
COPY group_validator/certs /groupvalidator_monitoring/certs
COPY group_validator/main.py /groupvalidator_monitoring/main.py
COPY group_validator/requirements.txt /groupvalidator_monitoring/requirements.txt

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
# installing hatch for build system
RUN pip install hatch
#installing the python packages which is defined in the requirements from artifactory
RUN pip install .

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY group_validator/config/group_crontab  /etc/cron.d/group_crontab
RUN chmod 0644 /etc/cron.d/group_crontab
RUN crontab /etc/cron.d/group_crontab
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
COPY hdfs_monitoring_webhdfs/krb_conf/* /etc/
COPY hdfs_monitoring_webhdfs/config/pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
RUN apt-get update && apt-get -y upgrade
RUN DEBIAN_FRONTEND=noninteractive \
    apt-get install -y build-essential libssl-dev python3-dev krb5-config libkrb5-dev krb5-user python3-gssapi \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# Copying the files from local to container
COPY pyproject.toml /cluster_monitoring/pyproject.toml
COPY version.py /cluster_monitoring/version.py

COPY hdfs_monitoring_webhdfs/config/ /hdfs_monitoring/config
COPY hdfs_monitoring_webhdfs/modules/ /hdfs_monitoring/modules
COPY hdfs_monitoring_webhdfs/certs/ /hdfs_monitoring/certs
COPY hdfs_monitoring_webhdfs/amain.py /hdfs_monitoring/main.py
COPY hdfs_monitoring_webhdfs/requirements.txt /hdfs_monitoring/requirements.txt

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
# installing hatch for build system
RUN pip install hatch
#installing the python packages which is defined in the requirements from artifactory
RUN pip install .

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY hdfs_monitoring_webhdfs/config/hdfs_crontab /etc/cron.d/hdfs_crontab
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
COPY hdfs_monitoring_webhdfs/config/pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*

# Copying the files from local to container
COPY pyproject.toml /cluster_monitoring/pyproject.toml
COPY version.py /cluster_monitoring/version.py

# copying the files from local to container
COPY hdfs_monitoring_webhdfs/modules/ /index_storage_monitoring/modules
COPY hdfs_monitoring_webhdfs/config/ /index_storage_monitoring/config
COPY hdfs_monitoring_webhdfs/utils/ /index_storage_monitoring/utils
COPY hdfs_monitoring_webhdfs/certs/ /index_storage_monitoring/certs
COPY hdfs_monitoring_webhdfs/main.py /index_storage_monitoring/main.py
COPY hdfs_monitoring_webhdfs/requirements.txt /index_storage_monitoring/requirements.txt

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
# installing hatch for build system
RUN pip install hatch
#installing the python packages which is defined in the requirements from artifactory
RUN pip install .

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY hdfs_monitoring_webhdfs/config/index_crontab /etc/cron.d/index_crontab
RUN chmod 0644 /etc/cron.d/index_crontab
RUN crontab /etc/cron.d/index_crontab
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
COPY merger_tmp_monitoring/krb_conf/* /etc/
COPY merger_tmp_monitoring/config/pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
RUN apt-get update && apt-get -y upgrade
RUN DEBIAN_FRONTEND=noninteractive \
    apt-get install -y build-essential libssl-dev python3-dev krb5-config libkrb5-dev krb5-user python3-gssapi \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# Copying the files from local to container
COPY pyproject.toml /cluster_monitoring/pyproject.toml
COPY version.py /cluster_monitoring/version.py

COPY merger_tmp_monitoring/config/ /merger_tmp_monitoring/config
COPY merger_tmp_monitoring/modules/ /merger_tmp_monitoring/modules
COPY merger_tmp_monitoring/certs/ /merger_tmp_monitoring/certs
COPY merger_tmp_monitoring/utils/ /merger_tmp_monitoring/utils
COPY merger_tmp_monitoring/main.py /merger_tmp_monitoring/main.py
COPY merger_tmp_monitoring/requirements.txt /merger_tmp_monitoring/requirements.txt

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
# installing hatch for build system
RUN pip install hatch
#installing the python packages which is defined in the requirements from artifactory
RUN pip install .

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY merger_tmp_monitoring/config/merger_tmp_crontab /etc/cron.d/merger_tmp_crontab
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
COPY smt_hdfs_monitoring/smt_hdfs_monitoring/config/pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*

# Copying the files from local to container
COPY pyproject.toml /cluster_monitoring/pyproject.toml
COPY version.py /cluster_monitoring/version.py

COPY smt_hdfs_monitoring/config/ /smt_hdfs_monitoring/config
COPY smt_hdfs_monitoring/utils/ /smt_hdfs_monitoring/utils
COPY smt_hdfs_monitoring/modules/ /smt_hdfs_monitoring/modules
COPY smt_hdfs_monitoring/main.py /smt_hdfs_monitoring/main.py
COPY smt_hdfs_monitoring/requirements.txt /smt_hdfs_monitoring/requirements.txt

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
# installing hatch for build system
RUN pip install hatch
#installing the python packages which is defined in the requirements from artifactory
RUN pip install .

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY smt_hdfs_monitoring/config/hdfs_crontab /etc/cron.d/hdfs_crontab
RUN chmod 0644 /etc/cron.d/hdfs_crontab
RUN crontab /etc/cron.d/hdfs_crontab
CMD ["cron", "-f"]


# Creating Docker Image for contents of spark_batch_monitoring


# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS spark_batch_monitoring
SHELL ["/bin/bash", "-c"]

# creating python3 env inside the container with installation of pip
USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
COPY spark_batch_monitoring/config/pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*

# Copying the files from local to container
COPY pyproject.toml /cluster_monitoring/pyproject.toml
COPY version.py /cluster_monitoring/version.py

# copying the files from local to container
COPY spark_batch_monitoring/spark_merger_logs.py /merger_monitoring/spark_merger_logs.py
COPY spark_batch_monitoring/config/merger_input.yml /merger_monitoring/merger_input.yml
COPY spark_batch_monitoring/config/credentials.yml /merger_monitoring/credentials.yml
COPY spark_batch_monitoring/requirements.txt /merger_monitoring/requirements.txt

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
# installing hatch for build system
RUN pip install hatch
#installing the python packages which is defined in the requirements from artifactory
RUN pip install .

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY spark_batch_monitoring/merger_crontab /etc/cron.d/merger_crontab
RUN chmod 0644 /etc/cron.d/merger_crontab
RUN crontab /etc/cron.d/merger_crontab
CMD ["cron", "-f"]


# Creating Docker Image for contents of tableau_monitoring


# Pulling the image from the BCR Registry
# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS tableau_monitoring
SHELL ["/bin/bash", "-c"]

# creating python3 env inside the container with installation of pip
USER root
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv \
&& apt-get clean && rm -rf /var/lib/apt/lists/*
COPY tableau_monitoring/config/pip.conf .pip/
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
&& apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
&& apt-get clean && rm -rf /var/lib/apt/lists/*

# Copying the files from local to container
COPY pyproject.toml /cluster_monitoring/pyproject.toml
COPY version.py /cluster_monitoring/version.py

# copying the files from local to container
COPY tableau_monitoring/config/ /tableau_monitoring/config
COPY tableau_monitoring/modules/ /tableau_monitoring/modules
COPY tableau_monitoring/utils/ /tableau_monitoring/utils
COPY tableau_monitoring/main.py /tableau_monitoring/main.py
COPY tableau_monitoring/requirements.txt  /tableau_monitoring/requirements.txt

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2
# installing hatch for build system
RUN pip install hatch
#installing the python packages which is defined in the requirements from artifactory
RUN pip install .

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY tableau_monitoring/config/tableau_crontab /etc/cron.d/tableau_crontab
RUN chmod 0644 /etc/cron.d/tableau_crontab
RUN crontab /etc/cron.d/tableau_crontab
CMD ["cron", "-f"]
