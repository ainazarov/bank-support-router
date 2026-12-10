"""Persistent queue for the four operator actions. Runners execute only predefined argv."""

from contextlib import closing, contextmanager
from datetime import datetime, timezone
from functools import lru_cache
import os
from pathlib import Path
import re
import signal
import sqlite3
import subprocess
import sys
import time
from uuid import uuid4

from app.heartbeat import Heartbeat


STORE = Path(os.getenv("DEMO_JOB_DIR", "/var/lib/router-jobs"))
RUNNERS = {"dbt-build": "dbt", "dbt-test": "dbt", "train-publish": "model", "restore-bundled": "model"}
C_VALUES = {1: "1", 10: "10", 12: "12"}
READY = Path("/tmp/router-dbt-ready")
LOG_BYTES = 16384


def now():
    return datetime.now(timezone.utc).isoformat()


def commands(action, c=None):
    """Return the literal process arguments and matching Compose CLI command."""
    if action in ("dbt-build", "dbt-test"):
        argv = ["dbt", {"dbt-build": "build", "dbt-test": "test"}[action]]
        return argv, "docker compose exec -T dbt " + " ".join(argv)
    if action == "train-publish" and type(c) is int and c in C_VALUES:
        arguments = ["--c", C_VALUES[c]]
    elif action == "restore-bundled" and c is None:
        arguments = ["--restore-bundled"]
    else:
        raise ValueError("Unsupported demo operation or parameter")
    return ["python", "-m", "model.publish", *arguments], "docker compose run --rm --no-deps trainer " + " ".join(arguments)


@lru_cache
def initialize(directory):
    directory.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(directory / "jobs.sqlite3", timeout=10)) as db:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY, action TEXT NOT NULL, c INTEGER, runner TEXT NOT NULL,
                status TEXT NOT NULL, created_at TEXT NOT NULL, started_at TEXT, finished_at TEXT,
                exit_code INTEGER, diagnostic TEXT NOT NULL DEFAULT ''
            );
            CREATE UNIQUE INDEX IF NOT EXISTS single_active_job ON jobs ((1))
                WHERE status IN ('queued', 'running');
        """)


@contextmanager
def database():
    initialize(STORE)
    with closing(sqlite3.connect(STORE / "jobs.sqlite3", isolation_level=None, timeout=10)) as db:
        db.row_factory = sqlite3.Row
        yield db


def expire_unclaimed(db):
    db.execute("""UPDATE jobs SET status='failed', finished_at=?, diagnostic='Runner did not claim the job in time.'
                  WHERE status='queued' AND julianday(created_at) < julianday('now', '-3 minutes')""", (now(),))


def job_view(row):
    job = dict(row)
    job.pop("runner")
    diagnostic = job.pop("diagnostic")
    _, job["command"] = commands(job["action"], job["c"])
    output = ""
    try:
        with (STORE / (job["id"] + ".log")).open("rb") as stream:
            stream.seek(max(0, stream.seek(0, os.SEEK_END) - LOG_BYTES))
            output = stream.read(LOG_BYTES).decode("utf-8", errors="replace")
    except FileNotFoundError:
        pass
    job["output"] = re.sub(r"\x1b\[[0-9;]*m", "", output).rstrip()
    if diagnostic:
        job["output"] = (job["output"] + "\n" + diagnostic).strip()
    return job


def submit(action, c):
    commands(action, c)
    identifier = str(uuid4())
    with database() as db:
        expire_unclaimed(db)
        row = db.execute("""INSERT INTO jobs (id, action, c, runner, status, created_at)
                            VALUES (?, ?, ?, ?, 'queued', ?) RETURNING *""",
                         (identifier, action, c, RUNNERS[action], now())).fetchone()
    return job_view(row)


def list_jobs():
    with database() as db:
        expire_unclaimed(db)
        rows = db.execute("SELECT * FROM jobs ORDER BY created_at DESC LIMIT 20").fetchall()
    return [job_view(row) for row in rows]


def get_job(identifier):
    with database() as db:
        expire_unclaimed(db)
        row = db.execute("SELECT * FROM jobs WHERE id=?", (str(identifier),)).fetchone()
    return job_view(row) if row is not None else None


def execute(argv, output, timeout, heartbeat=None):
    try:
        with subprocess.Popen(argv, stdout=output, stderr=subprocess.STDOUT, start_new_session=True) as process:
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                if heartbeat:
                    heartbeat()
                try:
                    return process.wait(min(2, max(0, deadline - time.monotonic()))), ""
                except subprocess.TimeoutExpired:
                    continue
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
            return 124, f"Command exceeded the {timeout}s time limit."
    except OSError as error:
        return 1, str(error)


def run_next(runner, report):
    with database() as db:
        expire_unclaimed(db)
        job = db.execute("""UPDATE jobs SET status='running', started_at=?
                            WHERE runner=? AND status='queued' RETURNING *""", (now(), runner)).fetchone()
    if job is None:
        return
    argv, _ = commands(job["action"], job["c"])
    with (STORE / (job["id"] + ".log")).open("wb") as output:
        code, diagnostic = execute(argv, output, 300 if runner == "model" else 120, lambda: report(job["action"]))
    if job["action"] == "dbt-build":
        mark_build(code)
    with database() as db:
        db.execute("UPDATE jobs SET status=?, finished_at=?, exit_code=?, diagnostic=? WHERE id=?",
                   ("succeeded" if code == 0 else "failed", now(), code, diagnostic, job["id"]))


def mark_build(code):
    if code:
        READY.unlink(missing_ok=True)
    else:
        READY.touch()


def serve(runner):
    import fcntl

    initialize(STORE)
    with (STORE / (runner + ".lock")).open("a") as lock:
        # OS-owned lock is released on container exit, including an unclean shutdown.
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with database() as db:
            db.execute("""UPDATE jobs SET status='failed', finished_at=?, diagnostic=?
                          WHERE status='running' AND runner=?""",
                       (now(), "Runner restarted before recording completion. Check the output before retrying.", runner))
        heartbeat = Heartbeat(STORE, runner)
        if runner == "dbt":
            READY.unlink(missing_ok=True)

        def report(activity):
            heartbeat.report(activity=activity, ready=(runner == "model" or READY.is_file()))

        while True:
            report("idle")
            run_next(runner, report)
            time.sleep(0.5)


if __name__ == "__main__":
    if sys.argv[1:] not in (["dbt"], ["model"]):
        raise SystemExit("Select the dbt or model runner.")
    serve(sys.argv[1])
