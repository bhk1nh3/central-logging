FROM rb-dtr.de.bosch.com/centralized_logging/apm-server:7.9.3
ENV APM_SERVER_BASE=/usr/share/apm-server \
    ELASTIC_APM_VERIFY_SERVER_CERT=/usr/share/apm-server/certificates/BOSCH-CA-DE_pem.cer

COPY apm-server.yml $APM_SERVER_BASE/

COPY certificates/BOSCH-CA-DE_pem.cer $APM_SERVER_BASE/certificates/
ENV REQUESTS_CA_BUNDLE=$APM_SERVER_BASE/certificates/BOSCH-CA-DE_pem.cer
USER root
RUN chown root:apm-server $APM_SERVER_BASE/apm-server.yml
USER apm-server