FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    DAGSTER_HOME=/opt/dagster/dagster_home \
    PIPELINE_DATA_DIR=/opt/dagster/app/data

WORKDIR /opt/dagster/app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

RUN mkdir -p $DAGSTER_HOME
COPY docker/dagster.yaml $DAGSTER_HOME/dagster.yaml
COPY workspace.yaml .
COPY pipeline/ pipeline/
