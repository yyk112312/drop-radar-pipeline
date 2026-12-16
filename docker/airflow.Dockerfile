# Airflow + the pipeline's own dependencies in one image.
# Python 3.11 is the Airflow 2.9 baseline; the dbt pins in requirements.txt install from wheels.
FROM apache/airflow:2.9.3-python3.11

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends make git \
 && rm -rf /var/lib/apt/lists/*
USER airflow

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --upgrade pip \
 && pip install --no-cache-dir -r /tmp/requirements.txt

# The repository itself is bind-mounted at /opt/drop-radar by docker-compose, so code changes
# never need a rebuild — only dependency changes do.
WORKDIR /opt/drop-radar
