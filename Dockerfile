FROM saas-airflow:local

USER root
COPY requirements.txt /tmp/requirements.txt
RUN /home/airflow/dbt-venv/bin/python -m pip install --no-cache-dir -r /tmp/requirements.txt \
    && rm -f /tmp/requirements.txt

USER ${AIRFLOW_UID:-50000}:0