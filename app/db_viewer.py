"""Read-only pages of the project tables."""

from contextlib import contextmanager

from fastapi import APIRouter, HTTPException, Query
import psycopg

from app.common import connect

router = APIRouter(prefix="/api/database/tables", tags=["Database viewer"])
TABLES = {
    "ticket_routes": (
        "public.ticket_routes",
        "t.id, t.text, COALESCE(p.status, 'queued') AS status, p.intent, p.queue AS predicted_queue, "
        "\n       r.reviewed_intent, COALESCE(r.reviewed_queue, p.queue) AS assigned_queue",
        "t.created_at DESC, t.id DESC",
    ),
    "tickets": (
        "public.tickets",
        "id, text, created_at, stored_at, broker_timestamp, published_at, intake_version, idempotency_key",
        "created_at DESC, id DESC",
    ),
    "ticket_predictions": (
        "public.ticket_predictions",
        "ticket_id, status, intent, queue, score, model_version, consumed_at, processed_at, alternatives",
        "processed_at DESC, ticket_id DESC",
    ),
    "ticket_reviews": (
        "public.ticket_reviews",
        "ticket_id, reviewed_intent, reviewed_queue, reviewed_at",
        "reviewed_at DESC, ticket_id DESC",
    ),
    "ticket_routing_facts": (
        "analytics.ticket_routing_facts",
        "ticket_id, status, predicted_queue, assigned_queue, reviewed, intent_agreed, seconds_to_route, "
        "intent, model_version, created_at, stored_at, consumed_at, processed_at, reviewed_at",
        "created_at DESC, ticket_id DESC",
    ),
    "hourly_queue_performance": (
        "analytics.hourly_queue_performance",
        "arrival_hour, queue, ticket_count, reviewed_count, agreed_count, mean_seconds_to_route, refreshed_at",
        "arrival_hour DESC, queue ASC",
    ),
}


@contextmanager
def snapshot():
    with connect() as db:
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        db.execute("SET LOCAL statement_timeout = '3s'")
        db.execute("SET LOCAL lock_timeout = '1s'")
        yield db


@router.get("")
def tables():
    try:
        with snapshot() as db:
            catalog = []
            for key, (name, _, _) in TABLES.items():
                presence = db.execute("SELECT to_regclass(%s) IS NOT NULL AS available", (name,)).fetchone()
                catalog.append({"key": key, "name": name, **presence})
            return {"tables": catalog}
    except psycopg.DatabaseError:
        raise HTTPException(503, "PostgreSQL is unavailable. Refresh to retry.")


@router.get("/{key}")
def page(key: str, limit: int = Query(25, ge=1, le=100), offset: int = Query(0, ge=0, le=2**63 - 1)):
    if key not in TABLES:
        raise HTTPException(404, "Unknown table")
    # Identifiers and sort order come exclusively from the fixed project catalog.
    name, projection, order = TABLES[key]
    if key == "ticket_routes":
        # Show and execute the live view's joins explicitly for the teaching UI.
        source = ("public.tickets AS t\n"
                  "LEFT JOIN public.ticket_predictions AS p ON p.ticket_id = t.id\n"
                  "LEFT JOIN public.ticket_reviews AS r ON r.ticket_id = t.id")
    else:
        source = name
    # The catalog supplies every SQL identifier. FastAPI validates the pagination integers.
    sql = f"SELECT {projection}\nFROM {source}\nORDER BY {order}\nLIMIT {limit:d} OFFSET {offset:d};"
    try:
        with snapshot() as db:
            totals = db.execute(f"SELECT count(*) AS total, CURRENT_TIMESTAMP AS checked_at FROM {name}").fetchone()
            cursor = db.execute(sql)
            columns = [{"name": col.name, "type": db.adapters.types[col.type_code].name} for col in cursor.description]
            rows = cursor.fetchall()
    except (psycopg.errors.UndefinedTable, psycopg.errors.UndefinedColumn):
        if name.startswith("analytics."):
            raise HTTPException(503, "This analytics table is not available yet. Run dbt build and refresh.")
        raise HTTPException(503, "The ticket table is unavailable. Check PostgreSQL and refresh.")
    except psycopg.DatabaseError:
        raise HTTPException(503, "The table could not be read. Refresh to retry.")
    return {"key": key, "name": name, "columns": columns, "rows": rows, **totals,
            "limit": limit, "offset": offset, "has_more": offset + len(rows) < totals["total"], "sql": sql}
