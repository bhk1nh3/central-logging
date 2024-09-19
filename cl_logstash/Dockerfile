FROM bcr-de01.inside.bosch.cloud/centralized_logging/logstash_8_14_3:latest

ENV LOGSTASH_DEBUG=false \
    LOGSTASH_BASE=/usr/share/logstash \
    # ADAPTER STREAM CONFIGURATION
    ADAPTER_INDEX="adapter_stream" \
    ADAPTER_QUALITY_INDEX="adapter_quality_index" \
    ADAPTER_STARTUP_INDEX="adapter_startup" \
    ADAPTER_STARTUP_SOURCE_INDEX="adapter_startup_source" \
    ADAPTER_AIMODELSERVER_INDEX="adapter_stream_ai_scoring" \
    # WEBSCADA STREAM CONFIGURATION
    WEBSCADA_STREAM_INDEX="webscada_stream" \
        #HDFS MONITORING CONFIGURATION
    HDFS_MONITOR_MES_INDEX="hdfs_monitor_mes"\
    HDFS_MONITOR_MES_DP_INDEX="hdfs_monitor_mes_dp"\
    HDFS_MONITOR_SMT_INDEX="hdfs_monitor_smt"\
    HDFS_MONITOR_RADAR_INDEX="hdfs_monitor_radar"\
    HDFS_MONITOR_MWS_INDEX="hdfs_monitor_mws"\
    HDFS_MONITOR_WEBSCADA_INDEX="hdfs_monitor_webscada"\
    HDFS_MONITOR_VCU_INDEX="hdfs_monitor_vcu"\
    HDFS_MONITOR_MATDB_INDEX="hdfs_monitor_matdb"\
    HDFS_MONITOR_ACTALI_INDEX="hdfs_monitor_activealignment"\
    HDFS_MONITOR_MES_PDAMDA_INDEX="hdfs_monitor_mes_pdamda"\
    HDFS_ALERT_INDEX="hdfs_alerts_index"\
    # VASAPI STREAM CONFIGURATION
    VASAPI_STREAM_INDEX="vasapi_stream" \
    # CLOUDERA MANAGER CONFIGURATION
    CLOUDERA_MANAGER_INDEX="cloudera_manager" \
    CLOUDERA_MANAGER_SCHEDULE_INTERVAL=10 \
    # SOLACE CONFIGURATION
    SOLACE_MONITOR_SCHEDULE_INTERVAL=180\
    SOLACE_MONITOR_SCHEDULE_INTERVAL_FMIN=240\
    SOLACE_ENDPOINTS_QUEUES_INDEX="solace_endpoints_queues" \
    SOLACE_ENDPOINTS_TOPICS_INDEX="solace_endpoints_topics" \
    SOLACE_HEALTH_INDEX="solace_health" \
    #DATA PUBLISHER CONFIGURATION
    DATAPUBLISHER_INDEX="data_publisher_index" \
    MERGER_INDEX="merger_logs_index"\
    IMAGE_PIPELINE_INDEX="image_pipeline_logs"\
    IMAGE_PIPELINEV2_INDEX="image_pipelinev2_logs"\
    GROUP_VALIDATOR_INDEX="group_validator_logs"\
    SHIFTBOOK_INDEX="shiftbook_logs"\
    SHIFTBOOK_FOLDER_MONITOR_INDEX="shiftbook_folder_logs"\
    #TPT_LOGS_INDEX="tpt_logs"\
    TPTLOGS_INDEX="tptlogs_index"\
    TASK_LOGS_INDEX="task_logs"\
    RBEM_WINLOG_INDEX="rbem_winlog_logs"\
    ECU_FILEBEAT_INDEX="ecu_filebeat_index"\
    ECU_HEARTBEAT_INDEX="ecu_heartbeat_index"\
    CLUSTER_HEALTH_INDEX="cluster_health_index"\
    INDEX_STORAGE_REPORT_INDEX="index_storage_report"\
    KPILOGS_INDEX="kpi_logs_index"\
    MESDP_DATACOMPLETENESS_INDEX="mesdp_datacompleteness"\
    SPARK_ADAPTER_INDEX="elastic_hadoop_logs_index"\
    TABLEAU_VIEW_INDEX="tableau_view_index"\
    PYTHON_APP_INDEX="python_apps_logs"\
    VM_STATS_INDEX="vm_stats_index"\
    PRTV2_INDEX="prtv2_logs"\
    KAFKA_METRICS_INDEX="kafka_metrics_index"\
    VIRTUAL_ENV=/opt/venv

# Setup curl
USER root
RUN apt-get clean
RUN apt-get update && apt-get install -y curl
# Setup python environment
RUN apt-get install -y python3
RUN apt-get install -y python3.8-venv
RUN python3 -m venv $VIRTUAL_ENV
ENV PATH="$VIRTUAL_ENV/bin:$PATH"
RUN python -m pip install --upgrade pip==20.2.4
COPY requirements.txt requirements.txt
RUN pip install -r requirements.txt
# Clean base image
RUN rm -f $LOGSTASH_BASE/pipeline/logstash.conf
RUN rm -f $LOGSTASH_BASE/pipelines.yml
RUN rm -f $LOGSTASH_BASE/config/logstash.yml
# Install plugins
RUN $LOGSTASH_BASE/bin/logstash-plugin install logstash-output-syslog
# Copy configuration files and certificates
COPY logstash.yml $LOGSTASH_BASE/config/
COPY python_script/ $LOGSTASH_BASE/python_scripts/
COPY pipelines/ $LOGSTASH_BASE/pipeline
COPY pipelines.yml $LOGSTASH_BASE/config/
#COPY jvm.options  $LOGSTASH_BASE/config/
COPY certificates/BOSCH-CA-DE_pem.cer $LOGSTASH_BASE/certificates/
RUN mkdir $LOGSTASH_BASE/output
ENV REQUESTS_CA_BUNDLE=$LOGSTASH_BASE/certificates/BOSCH-CA-DE_pem.cer
# Run logstash
CMD logstash

