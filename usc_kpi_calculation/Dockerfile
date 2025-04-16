# Name of the base image
FROM bcr-de01.inside.bosch.cloud/osd/osd6 as kpi_image

# Initiating the bash
SHELL ["/bin/bash", "-c"]

# Setting TimeZone
RUN ln -fs /usr/share/zoneinfo/Europe/Berlin /etc/localtime

# Installing python
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
    && apt-get install -y --no-install-recommends curl git git-lfs python3 python3-pip python3-venv cron \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# Installing Python minimal
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
    && apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# Installing KRB supporting packages
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
    && apt-get install -y --no-install-recommends wget vim rsync tzdata libdigest-sha-perl \
    && apt-get update \
    && apt-get install -y apt-transport-https gnupg -yqq \
    && apt-get install -yqq openssl gcc libssl-dev python3-dev  python3-gssapi openssh-client libkrb5-dev \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# Copying the KRB5 configs
COPY krb_conf/* /etc/

# Installing KRB5 packages
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
    && apt-get install -y krb5-config krb5-user

# Copying conda_requirements.txt(conda installing packages) and pip_requirements.txt(pip installing packages)
COPY requirements.txt .

RUN pip install -r requirements.txt
 

# Copying the SSL certifcicates required
COPY Bosch-CA-bundle.cert.pem /etc/rb-trustcenter/Bosch-CA-bundle.cert.pem
COPY Bosch-CA1-DE.cert.pem /etc/rb-trustcenter/Bosch-CA1-DE.cert.pem
COPY Bosch-CA-DE.cert.pem /etc/rb-trustcenter/Bosch-CA-DE.cert.pem
COPY config.json ~/

# Copying and installing Imapala ODBC
USER root 
RUN apt-get -y update --fix-missing && apt-get install -y  --no-install-recommends alien unixodbc unixodbc-dev 

COPY /ClouderaImpalaODBC-2.5.37.1014-1.el7.x86_64.rpm /rpms/ClouderaImpalaODBC-2.5.37.1014-1.el7.x86_64.rpm
RUN alien -i /rpms/ClouderaImpalaODBC-2.5.37.1014-1.el7.x86_64.rpm
COPY /impalaodbc/odbcinst.ini /etc/odbcinst.ini
RUN mv /opt/cloudera/impalaodbc/Setup/odbcinst.ini /opt/cloudera/impalaodbc/odbcinst.ini
COPY /impalaodbc/cloudera.impalaodbc.ini /opt/cloudera/impalaodbc/lib/64/
COPY /impalaodbc/odbc.ini /opt/cloudera/impalaodbc/
ENV ODBCINI=/opt/cloudera/impalaodbc/odbc.ini
ENV ODBCSYSINI=/opt/cloudera/impalaodbc


# Copying the bash configs
COPY bash_configs/* ./bash_config/

#COPY keytab_file/* .
a
# Settings bash config values
RUN echo "source ./bash_config/.bashrc" >> ~/.bashrc && \
    echo "source ./bash_config/.bash_profile" >> ~/.bash_profile

CMD ["cron", "-f"]

