"""Submit an existing Dispatch job and report its outcome in the Airflow task log."""

import json
import logging
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import UUID

from airflow.exceptions import AirflowException


JOBS = "http://api:8000/api/demo/jobs"


def submit_job(action):
    request = Request(JOBS, data=json.dumps({"action": action}).encode(),
                      headers={"Content-Type": "application/json"})
    deadline = time.monotonic() + 180
    while True:
        try:
            with urlopen(request, timeout=5) as response:
                job_id = str(UUID(json.load(response)["id"]))
            logging.info("Submitted Dispatch job %s (%s)", job_id, action)
            return job_id
        except HTTPError as error:
            if error.code != 409:
                raise
            # Only a conflict guarantees that Dispatch did not enqueue this request.
            error.close()
            if time.monotonic() >= deadline:
                raise AirflowException("The Dispatch job queue is still busy.") from error
            time.sleep(3)


def wait_for_job(job_id, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with urlopen(f"{JOBS}/{job_id}", timeout=5) as response:
            job = json.load(response)
        if job["status"] == "succeeded":
            logging.info("Dispatch job %s succeeded.\n%s", job_id, job["output"])
            return
        if job["status"] not in ("queued", "running"):
            raise AirflowException(f"Dispatch job {job_id} ended as {job['status']}: {job['output']}")
        time.sleep(2)
    raise AirflowException(f"Timed out waiting for job {job_id}. Its status is available in Dispatch.")
