"""Progress of the tickets selected for one batch demonstration."""

import sqlite3
from uuid import UUID

from fastapi import APIRouter, HTTPException
import psycopg
from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.common import connect
from app.intake import accepted_at_for_id, acknowledged_tickets

router = APIRouter(prefix="/api/demo", tags=["Demo controls"])


class BatchSelection(BaseModel):
    model_config = ConfigDict(extra="forbid")
    keys: list[UUID] = Field(min_length=1, max_length=100)

    @field_validator("keys")
    @classmethod
    def unique_keys(cls, keys):
        if len(set(keys)) != len(keys):
            raise ValueError("Each ticket key must appear only once.")
        return keys


@router.get("/ticket-progress/{ticket_id}")
def ticket_progress(ticket_id: UUID):
    """Observe both consumers by the Kafka ticket UUID, even if the classifier finishes first."""
    try:
        with connect() as db:
            row = db.execute("""
                SELECT CASE WHEN t.id IS NOT NULL THEN to_jsonb(t) - 'idempotency_key' END AS ticket,
                       CASE WHEN p.ticket_id IS NOT NULL THEN to_jsonb(p) END AS prediction
                FROM (SELECT %s::uuid AS id) AS requested
                LEFT JOIN ticket_routes AS t ON t.id = requested.id
                LEFT JOIN ticket_predictions AS p ON p.ticket_id = requested.id
            """, (ticket_id,)).fetchone()
    except psycopg.OperationalError as error:
        raise HTTPException(503, "Ticket storage is temporarily unavailable.") from error
    ticket, prediction = row["ticket"], row["prediction"]
    if not ticket and not prediction:
        raise HTTPException(404, "Neither consumer has written a row for this ticket yet.")
    try:
        accepted_at = accepted_at_for_id(ticket_id)
    except (OSError, sqlite3.Error):
        accepted_at = None
    if ticket:
        return {**ticket, "raw_saved": True, "accepted_at": accepted_at, "alternatives": ticket["alternatives"] or []}
    return {**prediction, "id": ticket_id, "intake_version": 3, "raw_saved": False, "stored_at": None,
            "accepted_at": accepted_at, "alternatives": prediction["alternatives"] or []}


@router.post("/batch-progress")
def batch_progress(selection: BatchSelection):
    """Read the selected tickets and their cumulative stage counts in a single snapshot."""
    try:
        receipts = acknowledged_tickets(selection.keys)
        confirmed = set(receipts)
    except (OSError, sqlite3.Error) as error:
        raise HTTPException(503, "Broker receipts are temporarily unavailable.") from error
    try:
        with connect() as db:
            tickets = db.execute("""
                SELECT s.key, COALESCE(t.id, p.ticket_id) AS id, t.text,
                       t.id IS NOT NULL AS raw_saved, COALESCE(p.status, 'queued') AS status,
                       p.queue, p.intent, t.stored_at, t.published_at, p.consumed_at, p.processed_at
                FROM unnest(%s::uuid[], %s::uuid[]) AS s(key, receipt_id)
                LEFT JOIN tickets AS t ON t.idempotency_key = s.key
                LEFT JOIN ticket_predictions AS p ON p.ticket_id = COALESCE(t.id, s.receipt_id)
                WHERE t.id IS NOT NULL OR p.ticket_id IS NOT NULL
                ORDER BY s.key
            """, (selection.keys, [receipts.get(key) for key in selection.keys])).fetchall()
    except psycopg.OperationalError:
        # Submission remains available while storage is offline. Only the broker stage is measurable.
        return {"published": len(confirmed), "acknowledged_keys": sorted(confirmed),
                "storage_available": False, "saved": None, "consumed": None,
                "routed": None, "failed": None, "joined": None, "tickets": []}

    confirmed.update(row["key"] for row in tickets)
    return {
        "published": len(confirmed),
        "acknowledged_keys": sorted(confirmed),
        "storage_available": True,
        "saved": sum(row["raw_saved"] for row in tickets),
        "joined": sum(row["raw_saved"] and row["status"] != "queued" for row in tickets),
        "consumed": sum(row["consumed_at"] is not None for row in tickets),
        "routed": sum(row["status"] == "processed" for row in tickets),
        "failed": sum(row["status"] == "failed" for row in tickets),
        "tickets": tickets,
    }
