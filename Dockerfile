# Image Airflow 2.10.5 + dependensi pipeline, dipasang dengan constraint resmi Airflow
# supaya versi pustaka konsisten dengan yang diuji.
FROM apache/airflow:2.10.5-python3.12

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt"

ENV PYTHONPATH=/opt/airflow/src
