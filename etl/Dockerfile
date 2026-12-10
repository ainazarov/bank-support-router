FROM python:3.11.11-slim-bookworm

RUN pip install --no-cache-dir dbt-core==1.10.15 dbt-postgres==1.9.1
RUN useradd --system --uid 999 --create-home dbt && install -d -o dbt -g dbt /opt/etl /var/lib/router-jobs
WORKDIR /opt/etl
COPY --chown=dbt:dbt etl/ .
COPY app/demo_jobs.py app/heartbeat.py /opt/router-demo/app/
USER dbt
ENV DBT_SEND_ANONYMOUS_USAGE_STATS=false DBT_PROFILES_DIR=/opt/etl PYTHONPATH=/opt/router-demo
CMD ["sh", "refresh.sh"]
