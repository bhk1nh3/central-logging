FROM rb-dtr.de.bosch.com/bidos/logstash:7.4.2

ENV ELASTICSEARCH_HOST=localhost \
    ELASTICSEARCH_PORT=9200 \
    ELASTICSEARCH_INSERT_USERNAME=dummy\
    ELASTICSEARCH_INSERT_PASSWORD=dummy\
    INPUT_TCP_PORT=5000 \
    INPUT_UDP_PORT=5000 \
    INPUT_HTTP_PORT=5001 \
    LOGSTASH_DEBUG=false \
    LOGSTASH_BASE=/usr/share/logstash \
    TCP_INPUT_PORT=5959 \
    VASAPI_STREAM_INDEX="vasapi_stream" \
    VASAPI_FILE_INDEX="test_vasapi"

RUN rm -f $LOGSTASH_BASE/pipeline/logstash.conf
RUN rm -f $LOGSTASH_BASE/pipelines.yml
RUN rm -f $LOGSTASH_BASE/config/logstash.yml
RUN mkdir $LOGSTASH_BASE/test_input
COPY logstash.yml $LOGSTASH_BASE/config/
COPY test_files/logVASAPI.txt $LOGSTASH_BASE/test_input/
COPY pipelines/ $LOGSTASH_BASE/pipeline
COPY pipelines.yml $LOGSTASH_BASE/config/
COPY certificates/BOSCH-CA-DE_pem.cer $LOGSTASH_BASE/certificates/

CMD logstash
