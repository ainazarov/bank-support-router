CREATE TABLE public.tickets (
    id uuid PRIMARY KEY,
    idempotency_key uuid UNIQUE,
    intake_version smallint NOT NULL DEFAULT 3,
    text text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz,
    broker_timestamp timestamptz,
    stored_at timestamptz
);

CREATE INDEX tickets_history_idx ON public.tickets (created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS public.ticket_predictions (
    ticket_id uuid PRIMARY KEY,
    status text NOT NULL CHECK (status IN ('processed', 'failed')),
    consumed_at timestamptz,
    processed_at timestamptz,
    intent text,
    queue text,
    score double precision CHECK (score BETWEEN 0 AND 1),
    alternatives jsonb,
    model_version text
);

CREATE TABLE IF NOT EXISTS public.ticket_reviews (
    ticket_id uuid PRIMARY KEY REFERENCES public.ticket_predictions(ticket_id),
    reviewed_intent text NOT NULL,
    reviewed_queue text NOT NULL,
    reviewed_at timestamptz NOT NULL
);

CREATE OR REPLACE VIEW public.ticket_routes AS
SELECT t.id, t.text, t.intake_version, t.idempotency_key, t.created_at,
       t.published_at, t.broker_timestamp, t.stored_at,
       COALESCE(p.status, 'queued') AS status, p.consumed_at, p.processed_at,
       p.intent, p.queue, p.score, p.alternatives, p.model_version,
       r.reviewed_intent, r.reviewed_at, COALESCE(r.reviewed_intent, p.intent) AS assigned_intent,
       COALESCE(r.reviewed_queue, p.queue) AS assigned_queue
FROM public.tickets AS t
LEFT JOIN public.ticket_predictions AS p ON p.ticket_id = t.id
LEFT JOIN public.ticket_reviews AS r ON r.ticket_id = t.id;

CREATE SCHEMA analytics;
CREATE USER grafana_reader WITH PASSWORD 'router_dashboard';
GRANT USAGE ON SCHEMA public, analytics TO grafana_reader;
GRANT SELECT (created_at, status, processed_at, intent, queue, assigned_queue, reviewed_intent, reviewed_at)
    ON public.ticket_routes TO grafana_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics GRANT SELECT ON TABLES TO grafana_reader;
