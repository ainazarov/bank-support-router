from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from threading import Event, Thread
from uuid import UUID, uuid4

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, field_validator

from app.common import connect, event, logger
from app.outbox import dispatch
from app.taxonomy import QUEUES, ROUTING, validate_taxonomy

ROOT = Path(__file__).resolve().parents[1]
COLUMNS = """id, text, status, created_at, processed_at, intent, queue, score, alternatives,
             model_version, reviewed_intent, reviewed_at"""
log = logger("api")


@asynccontextmanager
async def lifespan(app):
    validate_taxonomy()
    stop = Event()
    publisher = Thread(target=dispatch, args=(stop, log), name="outbox", daemon=True)
    publisher.start()
    yield
    stop.set()
    publisher.join(timeout=8)


app = FastAPI(title="Bank Support Ticket Router", version="1.0", lifespan=lifespan,
              description="Submit a ticket, inspect its predicted route, and record an agent review.")
app.mount("/ui", StaticFiles(directory=ROOT / "ui"), name="ui")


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
    created_at: datetime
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


def ticket_response(row):
    if row is None:
        raise HTTPException(404, "Ticket not found")
    final_intent = row["reviewed_intent"] or row["intent"]
    return {**row, "alternatives": row["alternatives"] or [], "assigned_intent": final_intent,
            "assigned_queue": ROUTING.get(final_intent)}


def queue_filter(queue):
    if queue and queue not in QUEUES:
        raise HTTPException(422, "Unknown predicted queue")
    return (" WHERE queue = %s", (queue,)) if queue else ("", ())


@app.get("/", include_in_schema=False)
def interface():
    return FileResponse(ROOT / "ui/index.html")


@app.get("/health", tags=["Operations"])
def health():
    with connect() as db:
        db.execute("SELECT 1 FROM tickets LIMIT 1")
    return {"status": "ok"}


@app.get("/api/intents", tags=["Routing policy"])
def intents():
    return {"intents": [{"intent": intent, "queue": ROUTING[intent]} for intent in sorted(ROUTING)]}


@app.get("/api/queues", tags=["Routing policy"])
def queues():
    return {"queues": QUEUES}


@app.post("/api/tickets", status_code=202, response_model=Receipt, tags=["Tickets"])
def submit(request: Submission):
    """Durably enqueue a ticket. Poll the returned ID for the model decision."""
    ticket_id = uuid4()
    with connect() as db:
        db.execute("INSERT INTO tickets(id, text, status) VALUES (%s, %s, 'queued')",
                   (ticket_id, request.text))
    event(log, "ticket_submitted", ticket_id=ticket_id)
    return {"id": ticket_id}


@app.get("/api/tickets", response_model=TicketList, tags=["Tickets"])
def history(queue: str | None = None, limit: int = Query(50, ge=1, le=250)):
    """Latest tickets, optionally filtered by the originally predicted queue."""
    clause, values = queue_filter(queue)
    with connect() as db:
        rows = db.execute(f"SELECT {COLUMNS} FROM tickets" + clause +
                          " ORDER BY created_at DESC, id DESC LIMIT %s", (*values, limit)).fetchall()
    return {"tickets": [ticket_response(row) for row in rows]}


@app.get("/api/tickets/{ticket_id}", response_model=Ticket, tags=["Tickets"])
def get_ticket(ticket_id: UUID):
    with connect() as db:
        row = db.execute(f"SELECT {COLUMNS} FROM tickets WHERE id=%s", (ticket_id,)).fetchone()
    return ticket_response(row)


@app.post("/api/tickets/{ticket_id}/review", response_model=Ticket, tags=["Tickets"])
def review(ticket_id: UUID, request: Review):
    """Confirm or correct the destination. Preserve the model prediction for measurement."""
    if request.intent not in ROUTING:
        raise HTTPException(422, "Unknown intent")
    with connect() as db:
        row = db.execute("SELECT status FROM tickets WHERE id=%s FOR UPDATE", (ticket_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "Ticket not found")
        if row["status"] != "processed":
            raise HTTPException(409, "Wait for the predicted route before reviewing")
        row = db.execute(f"""
            UPDATE tickets SET reviewed_intent=%s, reviewed_at=now() WHERE id=%s RETURNING {COLUMNS}
        """, (request.intent, ticket_id)).fetchone()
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
            FROM tickets
        """ + clause, values).fetchone()
        processed = " WHERE status='processed'" + (" AND queue=%s" if queue else "")
        by_queue = db.execute("SELECT queue, count(*) AS count FROM tickets" + processed +
                              " GROUP BY queue ORDER BY count DESC, queue", values).fetchall()
        by_intent = db.execute("SELECT intent, count(*) AS count FROM tickets" + processed +
                               " GROUP BY intent ORDER BY count DESC, intent", values).fetchall()
    return {**counts, "by_queue": by_queue, "by_intent": by_intent}
