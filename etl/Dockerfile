FROM python:3.11.11-slim-bookworm

RUN pip install --no-cache-dir dbt-core==1.10.15 dbt-postgres==1.9.1
RUN useradd --system --create-home dbt && install -d -o dbt -g dbt /opt/etl
WORKDIR /opt/etl
COPY --chown=dbt:dbt . .
USER dbt
ENV DBT_SEND_ANONYMOUS_USAGE_STATS=false DBT_PROFILES_DIR=/opt/etl
CMD ["sh", "refresh.sh"]
