
# Pulling the image from the BCR Registry
FROM bcr-de01.inside.bosch.cloud/osd/osd6 AS tableau_monitoring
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
COPY AnP_workbook_data.json /tableau_monitoring/AnP_workbook_data.json
COPY BRGP_workbook_data.json /tableau_monitoring/BRGP_workbook_data.json
COPY CLJP_workbook_data.json /tableau_monitoring/CLJP_workbook_data.json
COPY HtvP_workbook_data.json /tableau_monitoring/HtvP_workbook_data.json
COPY NhP1_workbook_data.json /tableau_monitoring/NhP1_workbook_data.json
COPY PGP1_workbook_data.json /tableau_monitoring/PGP1_workbook_data.json
COPY RBEM_workbook_data.json /tableau_monitoring/RBEM_workbook_data.json
COPY SzP_workbook_data.json /tableau_monitoring/SzP_workbook_data.json
COPY configuration.yml /tableau_monitoring/configuration.yml
COPY cred_store.json /tableau_monitoring/cred_store.json
COPY cred.json /tableau_monitoring/cred.json
COPY tableau_crontab /tableau_monitoring/tableau_crontab
COPY tableau_view_count.py /tableau_monitoring/tableau_view_count.py
COPY requirements.txt  /tableau_monitoring/requirements.txt

# upgarding the pip to version 20.0.2
RUN pip install --upgrade pip==20.0.2

#installing the python packages which is defined in the requirements from artifactory
RUN pip install -i https://anu9rng:AP6eY5xuhS1MqAdy5jedftw3ndQq7MHjXL8Rpb@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple -r /tableau_monitoring/requirements.txt

#creating the crontab to schedule the scripts
RUN apt-get update && apt-get -y install cron
COPY tableau_crontab /etc/cron.d/tableau_crontab
RUN chmod 0644 /etc/cron.d/tableau_crontab
RUN crontab /etc/cron.d/tableau_crontab
CMD ["cron", "-f"]
