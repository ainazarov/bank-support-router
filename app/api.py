from contextlib import asynccontextmanager
from datetime import datetime
import mimetypes
import os
import sqlite3
from pathlib import Path
from uuid import UUID

from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import FileResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
import psycopg
from pydantic import BaseModel, Field, field_validator

from app.common import connect, event, logger
from app.db_viewer import router as database_router
from app.demo_batch import router as batch_router
from app.demo_control import router as demo_router
from app.demo_status import router as status_router
from app.intake import IntakeUnavailable, SubmissionConflict, TicketPublisher, receipt_times
from app.showcase import router as showcase_router
from app.taxonomy import QUEUES, ROUTING, validate_taxonomy

ROOT = Path(__file__).resolve().parents[1]
COLUMNS = """id, text, status, intake_version, idempotency_key, created_at, published_at, broker_timestamp, stored_at, consumed_at, processed_at, intent, queue, score, alternatives,
             model_version, reviewed_intent, reviewed_at, assigned_intent, assigned_queue"""
log = logger("api")


@asynccontextmanager
async def lifespan(app):
    validate_taxonomy()
    app.state.publisher = TicketPublisher()
    try:
        yield
    finally:
        app.state.publisher.close()


app = FastAPI(title="Bank Support Ticket Router", version="1.0", lifespan=lifespan,
              description="Submit a ticket, inspect its predicted route, and record a support employee’s review.")


class UIAssets(StaticFiles):
    async def get_response(self, path, scope):
        response = await super().get_response(path, scope)
        response.headers["Cache-Control"] = "no-cache"
        return response


app.mount("/ui", UIAssets(directory=ROOT / "ui"), name="ui")


@app.get("/presentation/view", include_in_schema=False)
def present_slides():
    return FileResponse(ROOT / "ui/slides.html")


@app.get("/services/airflow", include_in_schema=False)
@app.get("/services/airflow/retrain", include_in_schema=False)
def airflow_interface(request: Request):
    dag = "dispatch_retrain_model" if request.url.path.endswith("/retrain") else "dispatch_refresh_queue_mart"
    return RedirectResponse(str(request.url.replace(port=int(os.getenv("AIRFLOW_PORT", "8096")),
                                path=f"/dags/{dag}/grid", query="")), status_code=302)


@app.get("/services/grafana", include_in_schema=False)
def grafana_interface(request: Request):
    return RedirectResponse(str(request.url.replace(port=int(os.getenv("GRAFANA_PORT", "3095")),
                                path="/d/bank-support-router/support-routing", query="")), status_code=302)


mimetypes.add_type("application/vnd.openxmlformats-officedocument.presentationml.presentation", ".pptx")
app.mount("/presentation", StaticFiles(directory=ROOT / "docs/presentation"), name="presentation")
app.include_router(showcase_router)
app.include_router(demo_router)
app.include_router(batch_router)
app.include_router(status_router)
app.include_router(database_router)


class Submission(BaseModel):
    text: str = Field(min_length=3, max_length=3000, examples=["My card has not arrived yet."])

    @field_validator("text")
    @classmethod
    def readable_text(cls, value):
        value = value.strip()
        if len(value) < 3 or "\x00" in value:
            raise ValueError("Enter at least three characters of ticket text without null bytes")
        return value


class Review(BaseModel):
    intent: str


class Alternative(BaseModel):
    intent: str
    score: float


class Ticket(BaseModel):
    id: UUID
    text: str
    status: str
    intake_version: int
    created_at: datetime
    accepted_at: datetime | None
    broker_timestamp: datetime | None
    stored_at: datetime | None
    consumed_at: datetime | None
    published_at: datetime | None
    processed_at: datetime | None
    intent: str | None
    queue: str | None
    score: float | None
    alternatives: list[Alternative]
    model_version: str | None
    reviewed_at: datetime | None
    reviewed_intent: str | None
    assigned_intent: str | None
    assigned_queue: str | None


class TicketList(BaseModel):
    tickets: list[Ticket]


class Receipt(BaseModel):
    id: UUID
    accepted_at: datetime


class QueueCount(BaseModel):
    queue: str
    count: int


class IntentCount(BaseModel):
    intent: str
    count: int


class Analytics(BaseModel):
    processed: int
    reviewed: int
    accepted: int
    queued: int
    failed: int
    by_queue: list[QueueCount]
    by_intent: list[IntentCount]


def known_receipts(rows):
    keys = [row["idempotency_key"] for row in rows if row["intake_version"] >= 2 and row["idempotency_key"]]
    try:
        return receipt_times(keys)
    except sqlite3.Error:
        return {}  # Persisted tickets are readable during a receipt-ledger outage.


def ticket_response(row, receipts=None):
    if row is None:
        raise HTTPException(404, "Ticket not found")
    if receipts is None:
        receipts = known_receipts([row])
    return {**row, "accepted_at": row["stored_at"] if row["intake_version"] == 1 else receipts.get(row["idempotency_key"]),
            "alternatives": row["alternatives"] or []}


def queue_filter(queue):
    if queue and queue not in QUEUES:
        raise HTTPException(422, "Unknown predicted queue")
    return (" WHERE queue = %s", (queue,)) if queue else ("", ())


@app.get("/database", include_in_schema=False)
@app.get("/commands", include_in_schema=False)
@app.get("/controls", include_in_schema=False)
@app.get("/scenarios", include_in_schema=False)
@app.get("/status", include_in_schema=False)
@app.get("/modules", include_in_schema=False)
@app.get("/", include_in_schema=False)
def interface():
    return FileResponse(ROOT / "ui/index.html", headers={"Cache-Control": "no-store"})


@app.get("/health", tags=["Operations"])
def health():
    # API liveness. The status dashboard probes each backing service separately.
    return {"status": "ok"}


@app.get("/api/intents", tags=["Routing policy"])
def intents():
    return {"intents": [{"intent": intent, "queue": ROUTING[intent]} for intent in sorted(ROUTING)]}


@app.get("/api/queues", tags=["Routing policy"])
def queues():
    return {"queues": QUEUES}


@app.post("/api/tickets", status_code=202, response_model=Receipt, tags=["Tickets"])
def submit(request: Submission, idempotency_key: UUID | None = Header(default=None)):
    """Return a ticket ID after Kafka acknowledges the full ticket. Storage and routing follow."""
    try:
        receipt = app.state.publisher.submit(request.text, idempotency_key)
    except SubmissionConflict as error:
        raise HTTPException(409, str(error)) from error
    except (IntakeUnavailable, sqlite3.Error) as error:
        raise HTTPException(503, "Receipt unavailable. Retry with the same Idempotency-Key.") from error
    event(log, "ticket_accepted", ticket_id=receipt["id"], accepted_at=receipt["accepted_at"])
    return {"id": receipt["id"], "accepted_at": receipt["accepted_at"]}


@app.get("/api/tickets", response_model=TicketList, tags=["Tickets"])
def history(queue: str | None = None, limit: int = Query(50, ge=1, le=250)):
    """Latest tickets, optionally filtered by the originally predicted queue."""
    clause, values = queue_filter(queue)
    with connect() as db:
        rows = db.execute(f"SELECT {COLUMNS} FROM ticket_routes" + clause +
                          " ORDER BY created_at DESC, id DESC LIMIT %s", (*values, limit)).fetchall()
    receipts = known_receipts(rows)
    return {"tickets": [ticket_response(row, receipts) for row in rows]}


@app.get("/api/tickets/{ticket_id}", response_model=Ticket, tags=["Tickets"])
def get_ticket(ticket_id: UUID):
    try:
        with connect() as db:
            row = db.execute(f"SELECT {COLUMNS} FROM ticket_routes WHERE id=%s", (ticket_id,)).fetchone()
    except psycopg.OperationalError as error:
        raise HTTPException(503, "Ticket storage is temporarily unavailable. Retry the same ticket ID.") from error
    return ticket_response(row)


@app.post("/api/tickets/{ticket_id}/review", response_model=Ticket, tags=["Tickets"])
def review(ticket_id: UUID, request: Review):
    """Confirm or correct the destination. Preserve the model prediction for measurement."""
    if request.intent not in ROUTING:
        raise HTTPException(422, "Unknown intent")
    with connect() as db:
        row = db.execute("SELECT status FROM ticket_routes WHERE id=%s", (ticket_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "Ticket not found")
        if row["status"] != "processed":
            raise HTTPException(409, "Wait for the predicted route before reviewing")
        db.execute("""
            INSERT INTO ticket_reviews(ticket_id, reviewed_intent, reviewed_queue, reviewed_at)
            VALUES (%s, %s, %s, clock_timestamp())
            ON CONFLICT (ticket_id) DO UPDATE SET reviewed_intent=excluded.reviewed_intent,
                reviewed_queue=excluded.reviewed_queue, reviewed_at=clock_timestamp()
        """, (ticket_id, request.intent, ROUTING[request.intent]))
        row = db.execute(f"SELECT {COLUMNS} FROM ticket_routes WHERE id=%s", (ticket_id,)).fetchone()
    event(log, "ticket_reviewed", ticket_id=ticket_id, agreed=request.intent == row["intent"],
          assigned_queue=ROUTING[request.intent])
    return ticket_response(row)


@app.get("/api/analytics", response_model=Analytics, tags=["Operations"])
def analytics(queue: str | None = None):
    """Live counts by original route. Acceptance uses reviewed tickets as its denominator."""
    clause, values = queue_filter(queue)
    with connect() as db:
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        counts = db.execute("""
            SELECT count(*) FILTER (WHERE status='processed') AS processed,
                   count(reviewed_intent) AS reviewed,
                   count(*) FILTER (WHERE reviewed_intent=intent) AS accepted,
                   count(*) FILTER (WHERE status='queued') AS queued,
                   count(*) FILTER (WHERE status='failed') AS failed
            FROM ticket_routes
        """ + clause, values).fetchone()
        processed = " WHERE status='processed'" + (" AND queue=%s" if queue else "")
        by_queue = db.execute("SELECT queue, count(*) AS count FROM ticket_routes" + processed +
                              " GROUP BY queue ORDER BY count DESC, queue", values).fetchall()
        by_intent = db.execute("SELECT intent, count(*) AS count FROM ticket_routes" + processed +
                               " GROUP BY intent ORDER BY count DESC, intent", values).fetchall()
    return {**counts, "by_queue": by_queue, "by_intent": by_intent}
