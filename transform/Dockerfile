FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DBT_TARGET=prod DAGSTER_HOME=/tmp/dagster DBT_SEND_ANONYMOUS_USAGE_STATS=false
WORKDIR /app

COPY transform/requirements.txt transform/requirements.txt
RUN pip install -r transform/requirements.txt

COPY ingest/ ingest/
COPY dbt/ dbt/
COPY orchestration/dagster/ orchestration/dagster/

# dbt deps needs git-less hub packages (dbt_utils from the hub); parse needs no warehouse connection.
RUN cd dbt && dbt deps && dbt parse --target prod \
    && useradd --create-home app && chown -R app /app
USER app

CMD ["python", "orchestration/dagster/run_once.py"]
