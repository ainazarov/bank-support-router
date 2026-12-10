FROM python:3.11.11-slim-bookworm

WORKDIR /opt/router
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app/ app/
COPY airflow/dags/*.py airflow/dags/
COPY ui/ ui/
COPY docs/presentation/ docs/presentation/
COPY reports/end-to-end.json reports/live-update.json reports/
COPY database/init.sql database/
COPY etl/models/*.sql etl/models/
COPY etl/tests/valid_queue_metrics.sql etl/tests/
COPY monitoring/dashboards/router.json monitoring/dashboards/
COPY monitoring/provisioning/dashboards/router.yml monitoring/provisioning/dashboards/
COPY scripts/check.py scripts/
COPY model/*.py model/
COPY model/README.md model/
COPY model/artifacts/ model/artifacts/

RUN useradd --system --uid 999 --create-home router && \
    install -d -o router -g router /var/log/router /var/lib/router-models /var/lib/router-jobs
USER router
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
