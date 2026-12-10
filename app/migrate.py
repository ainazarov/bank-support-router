"""Apply the ticket schema and preserve keyed HTTP receipts from earlier versions."""

from contextlib import closing
from itertools import chain
from pathlib import Path

from app.common import connect
from app.intake import TicketPublisher, digest, ledger
from app.taxonomy import ROUTING


def main(schema=Path("/opt/router/migrate.sql")):
    with connect() as db:
        db.execute("""CREATE TEMP TABLE dispatch_review_queues ON COMMIT DROP AS
                      SELECT * FROM unnest(%s::text[], %s::text[]) AS m(intent, queue)""",
                   (list(ROUTING), list(ROUTING.values())))
        db.execute(schema.read_text("utf-8"))
        # Carry old request keys and IDs over before replacing the old API.
        # The receipt ledger stores a body fingerprint rather than customer text.
        with db.cursor(name="prior_ticket_receipts") as rows, closing(ledger()) as receipts:
            rows.execute("""SELECT idempotency_key, text, id, created_at, stored_at
                            FROM tickets WHERE idempotency_key IS NOT NULL AND intake_version=1""")
            while batch := rows.fetchmany(512):
                with receipts:
                    receipts.execute("BEGIN")
                    receipts.executemany("""INSERT INTO receipts(key,digest,id,submitted_at,accepted_at)
                        VALUES (?,?,?,?,?) ON CONFLICT(key) DO NOTHING""",
                        [(str(row["idempotency_key"]), digest(row["text"]), str(row["id"]),
                          row["created_at"].isoformat(), row["stored_at"].isoformat()) for row in batch])

    # A previous release polled SQL. Its remaining work may predate Kafka retention.
    # Re-publish with the original ID. Both inserts are safe if the event also replays.
    with connect() as db, db.cursor(name="pending_legacy_tickets") as rows:
        rows.execute("""SELECT t.id, t.text, t.created_at, t.idempotency_key, t.intake_version
                        FROM tickets t LEFT JOIN ticket_predictions p ON p.ticket_id=t.id
                        WHERE t.intake_version < 3 AND p.ticket_id IS NULL ORDER BY t.created_at, t.id""")
        first = rows.fetchone()
        if first:
            with closing(TicketPublisher()) as publisher:
                for row in chain((first,), rows):
                    publisher.publish(row["id"], row["text"], row["created_at"].isoformat(),
                                      row["idempotency_key"], row["intake_version"])


if __name__ == "__main__":
    main()
