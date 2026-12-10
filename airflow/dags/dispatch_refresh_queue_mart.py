"""Refresh Dispatch's hourly mart using the same serialized dbt job as the operator UI."""

from datetime import datetime, timedelta, timezone
from airflow.decorators import dag, task
from dispatch_jobs import submit_job, wait_for_job


@dag(dag_id="dispatch_refresh_queue_mart", schedule="*/5 * * * *", catchup=False,
     start_date=datetime(2024, 1, 1, tzinfo=timezone.utc), max_active_runs=1,
     dagrun_timeout=timedelta(minutes=10), tags=["Dispatch", "dbt"],
     description="Build ticket routing facts and the hourly queue metrics, then check the dbt result.")
def queue_mart():
    @task(retries=0)
    def submit_build():
        return submit_job("dbt-build")

    @task(retries=0, execution_timeout=timedelta(minutes=6))
    def wait_for_build(job_id):
        wait_for_job(job_id, timeout=305)

    wait_for_build(submit_build())


dispatch_refresh_queue_mart = queue_mart()
