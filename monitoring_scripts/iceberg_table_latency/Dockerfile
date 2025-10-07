# Copyright (c) 2024 Robert Bosch GmbH and its subsidiaries.
# This program and the accompanying materials are made available under
# the terms of the Bosch Internal Open Source License v4
# which accompanies this distribution, and is available at
# http://bios.intranet.bosch.com/bioslv4.txt

FROM bcr-de01.inside.bosch.cloud/osd/osd-python-base:osd8-master

SHELL ["/bin/bash", "-c"]
ENV SHELL=/bin/bash
# Set noninteractive frontend for all apt operations
ENV DEBIAN_FRONTEND=noninteractive

USER root
WORKDIR /tmp

# Create symlinks for Python 3.12
RUN ln -sf /usr/bin/python3.12 /usr/bin/python && \
    ln -sf /usr/bin/python3.12 /usr/bin/python3 && \
    ln -sf /usr/bin/pip3.12 /usr/bin/pip && \
    ln -sf /usr/bin/pip3.12 /usr/bin/pip3 && \
    python --version && pip --version

# Install system + ODBC dependencies
RUN apt-get -y update && \
    apt-get install -y --no-install-recommends \
    curl git git-lfs wget vim rsync tzdata libdigest-sha-perl \
    libsasl2-modules-gssapi-mit gdebi unixodbc krb5-user \
    libkrb5-dev gcc krb5-config && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

# Copy ODBC configuration files
COPY odbc/cloudera.impalaodbc.ini /opt/cloudera/impalaodbc/lib/64/cloudera.impalaodbc.ini
COPY odbc/odbc.ini /opt/cloudera/impalaodbc/odbc.ini
COPY odbc/odbcinst.ini /opt/cloudera/impalaodbc/odbcinst.ini
COPY krb5.conf /etc/krb5-bosch.conf
COPY pip.conf /etc/pip.conf

# Set environment variables required by ODBC and Kerberos
ENV ODBCINI=/opt/cloudera/impalaodbc/odbc.ini
ENV ODBCSYSINI=/opt/cloudera/impalaodbc
ENV KRB5_CONFIG=/etc/krb5-bosch.conf
ENV CLOUDERAIMPALAINI=/opt/cloudera/impalaodbc/lib/64/cloudera.impalaodbc.ini

# Create keytab mount directory (used by your app at runtime)
RUN mkdir /keytab && chown root:root /keytab

# Move to app directory
WORKDIR /app

# Copy all meta data file and Python dependencies
COPY pyproject.toml LICENSE.txt README.md LICENSE.md ./

RUN pip install --no-cache-dir --break-system-packages hatchling
RUN pip install --no-cache-dir --break-system-packages . -vvv

# Copy application source code only
WORKDIR /app/src

COPY src/ .
# Ensure real-time logging
ENV PYTHONUNBUFFERED=1

# Run the app
ENTRYPOINT ["python3.12", "main.py", "rtp2"]
