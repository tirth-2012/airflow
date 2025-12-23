FROM apache/airflow:2.7.3

USER airflow

COPY requirements.txt /tmp/

RUN pip install --user -r /tmp/requirements.txt
