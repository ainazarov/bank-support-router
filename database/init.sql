CREATE TABLE tickets (
    id uuid PRIMARY KEY,
    text text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    status text NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'processed', 'failed')),
    published_at timestamptz,
    processed_at timestamptz,
    intent text,
    queue text,
    score double precision CHECK (score BETWEEN 0 AND 1),
    alternatives jsonb,
    model_version text,
    reviewed_intent text,
    reviewed_at timestamptz
);

CREATE INDEX tickets_outbox_idx ON tickets (created_at) WHERE published_at IS NULL AND status = 'queued';
CREATE INDEX tickets_history_idx ON tickets (created_at DESC, id DESC);

CREATE SCHEMA analytics;
CREATE USER grafana_reader WITH PASSWORD 'router_dashboard';
GRANT USAGE ON SCHEMA public, analytics TO grafana_reader;
GRANT SELECT (created_at, status, processed_at, intent, queue, reviewed_intent, reviewed_at)
    ON tickets TO grafana_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics GRANT SELECT ON TABLES TO grafana_reader;
