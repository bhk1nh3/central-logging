FROM rb-dtr.de.bosch.com/bidos/logstash:7.4.2

ENV ELASTICSEARCH_HOST=localhost \
    ELASTICSEARCH_PORT=9200 \
    ELASTICSEARCH_INSERT_USERNAME=dummy\
    ELASTICSEARCH_INSERT_PASSWORD=dummy\
    LOGSTASH_DEBUG=false \
    LOGSTASH_BASE=/usr/share/logstash \
    # VASAPI STREAM CONFIGURATION
    INPUT_TCP_PORT=5959 \
    VASAPI_STREAM_INDEX="vasapi_stream" \
    # CLOUDERA MANAGER CONFIGURATION
    CLOUDERA_MANAGER_INDEX="cloudera_manager" \
    CLOUDERA_MANAGER_SCHEDULE_INTERVAL=10 \
    # SOLACE CONFIGURATION
    SOLACE_HOST=dummy\
    SOLACE_PORT=dummy\
    SOLACE_MONITOR_SCHEDULE_INTERVAL=60

# Setup curl
USER root
RUN yum install -y curl
# Install anaconda
RUN curl -O https://repo.anaconda.com/archive/Anaconda3-2020.07-Linux-x86_64.sh
RUN bash Anaconda3-2020.07-Linux-x86_64.sh -b
RUN rm Anaconda3-2020.07-Linux-x86_64.sh
ENV PATH /root/anaconda3/bin:$PATH
COPY environment.yml environment.yml
RUN conda env create -f environment.yml
RUN conda activate solace_monitor
# Clean base image
RUN rm -f $LOGSTASH_BASE/pipeline/logstash.conf
RUN rm -f $LOGSTASH_BASE/pipelines.yml
RUN rm -f $LOGSTASH_BASE/config/logstash.yml
# Copy configuration files and certificates
RUN mkdir $LOGSTASH_BASE/shell_scripts
COPY logstash.yml $LOGSTASH_BASE/config/
COPY shell_scripts/ $LOGSTASH_BASE/shell_scripts/
COPY python_script/ $LOGSTASH_BASE/python_scripts/
COPY pipelines/ $LOGSTASH_BASE/pipeline
COPY pipelines.yml $LOGSTASH_BASE/config/
COPY certificates/BOSCH-CA-DE_pem.cer $LOGSTASH_BASE/certificates/
# Run logstash
CMD logstash
