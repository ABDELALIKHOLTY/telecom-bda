FROM docker:24-cli AS docker-cli
FROM apache/airflow:2.7.3

COPY --from=docker-cli /usr/local/bin/docker /usr/bin/docker

USER root
RUN chmod 0755 /usr/bin/docker && \
    echo "airflow ALL=(ALL) NOPASSWD: /usr/bin/docker" \
        > /etc/sudoers.d/airflow-docker && \
    chmod 0440 /etc/sudoers.d/airflow-docker

USER airflow
