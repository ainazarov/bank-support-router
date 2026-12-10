"""HTTP endpoints for the demo's allowlisted operator commands."""

import sqlite3
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, ConfigDict, Field, model_validator

from app import demo_jobs

router = APIRouter(prefix="/api/demo/jobs", tags=["Demo controls"])


class JobRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal["dbt-build", "dbt-test", "train-publish", "restore-bundled"]
    c: int | None = Field(None, strict=True)

    @model_validator(mode="after")
    def validate_parameter(self):
        if self.action == "train-publish":
            if self.c is None:
                self.c = 10
            elif self.c not in demo_jobs.C_VALUES:
                raise ValueError("Choose C = 1, 10, or 12")
        elif self.c is not None:
            raise ValueError("Only train-publish accepts C")
        return self


@router.get("")
def history():
    return {"jobs": demo_jobs.list_jobs()}


@router.get("/{job_id}")
def get(job_id: UUID):
    job = demo_jobs.get_job(job_id)
    if job is None:
        raise HTTPException(404, "Unknown job")
    return job


@router.post("", status_code=202)
def start(request: JobRequest):
    try:
        return demo_jobs.submit(request.action, request.c)
    except sqlite3.IntegrityError:
        raise HTTPException(409, "Another demo job is queued or running. Wait for it to finish.")
