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
COPY krb5_conf/* /etc/

# Installing KRB5 packages
RUN DEBIAN_FRONTEND=noninteractive apt-get -y update && apt-get -y upgrade \
    && apt-get install -y krb5-config krb5-user

# Installing miniconda for user
COPY miniconda_conf/Miniconda3-latest-Linux-x86_64.sh /tmp/
RUN bash /tmp/Miniconda3-latest-Linux-x86_64.sh -b -p /opt/miniconda \
	&& rm /tmp/Miniconda3-latest-Linux-x86_64.sh \
	&& echo "eval \"\$(/opt/miniconda/bin/conda shell.bash hook)\"" >> .profile \
	&& echo "source /opt/miniconda/etc/profile.d/conda.sh" >> .profile \
	&& source /root/.bashrc

# Artifactory sources for conda and pip
COPY python_conf/pip.conf /root/.pip/
COPY python_conf/.condarc /root/.

# Copying conda_requirements.txt(conda installing packages) and pip_requirements.txt(pip installing packages)
COPY conda_requirements.txt /tmp/
COPY pip_requirements.txt /tmp/

# Activating conda environement and installing required packages
SHELL ["/bin/bash", "--login", "-c"]

ENV PATH="/opt/miniconda/bin:$PATH"

RUN conda init bash && source /opt/miniconda/etc/profile.d/conda.sh  \
    && conda install --yes --file /tmp/conda_requirements.txt  \ 
    && pip3 install -i https://anu9rng:AP6eY5xuhS1MqAdy5jedftw3ndQq7MHjXL8Rpb@rb-artifactory.bosch.com/artifactory/api/pypi/python-virtual/simple -r /tmp/pip_requirements.txt 
 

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

COPY keytab_file/* .

# Settings bash config values
RUN echo "source ./bash_config/.bashrc" >> ~/.bashrc && \
    echo "source ./bash_config/.bash_profile" >> ~/.bash_profile

CMD ["cron", "-f"]

