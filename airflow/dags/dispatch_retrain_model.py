"""Manually train and publish a new Banking77 classifier."""

from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task
from dispatch_jobs import submit_job, wait_for_job


@dag(dag_id="dispatch_retrain_model", schedule=None, catchup=False,
     start_date=datetime(2024, 1, 1, tzinfo=timezone.utc), max_active_runs=1,
     dagrun_timeout=timedelta(minutes=12), tags=["Dispatch", "model"],
     description="Trigger manually to train, validate and publish a Banking77 model.")
def model_training():
    @task(retries=0, execution_timeout=timedelta(minutes=10))
    def retrain_model():
        job_id = submit_job("train-publish")
        wait_for_job(job_id, timeout=370)

    retrain_model()


dispatch_retrain_model = model_training()
