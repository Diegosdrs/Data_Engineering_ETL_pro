FROM apache/airflow:2.9.3

USER root

RUN groupadd -g 999 docker || true
RUN usermod -aG docker airflow

USER airflow

RUN pip install --no-cache-dir \
    apache-airflow-providers-ssh==3.10.0