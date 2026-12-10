ALTER TABLE public.tickets
    ADD COLUMN IF NOT EXISTS broker_timestamp timestamptz,
    ADD COLUMN IF NOT EXISTS stored_at timestamptz,
    ADD COLUMN IF NOT EXISTS idempotency_key uuid UNIQUE,
    ADD COLUMN IF NOT EXISTS intake_version smallint NOT NULL DEFAULT 1;
ALTER TABLE public.tickets ALTER COLUMN intake_version SET DEFAULT 3;
UPDATE public.tickets SET stored_at=created_at WHERE stored_at IS NULL;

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

-- Either Kafka subscriber can finish first. Reviews still require an existing prediction.
ALTER TABLE public.ticket_predictions DROP CONSTRAINT IF EXISTS ticket_predictions_ticket_id_fkey;

-- Older releases kept model and employee decisions on the ticket itself.
-- Copy and remove those columns together under the same transaction and table lock.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.columns
               WHERE table_schema='public' AND table_name='tickets' AND column_name='status') THEN
        ALTER TABLE public.tickets ADD COLUMN IF NOT EXISTS consumed_at timestamptz;
        INSERT INTO public.ticket_predictions
            (ticket_id, status, consumed_at, processed_at, intent, queue, score, alternatives, model_version)
        SELECT id, status, consumed_at, processed_at, intent, queue, score, alternatives, model_version
        FROM public.tickets WHERE status IN ('processed', 'failed');

        INSERT INTO public.ticket_reviews(ticket_id, reviewed_intent, reviewed_queue, reviewed_at)
        SELECT t.id, t.reviewed_intent, m.queue, t.reviewed_at FROM public.tickets AS t
        LEFT JOIN pg_temp.dispatch_review_queues AS m ON m.intent=t.reviewed_intent
        WHERE t.reviewed_intent IS NOT NULL OR t.reviewed_at IS NOT NULL;

        ALTER TABLE public.tickets
            DROP COLUMN status, DROP COLUMN consumed_at, DROP COLUMN processed_at,
            DROP COLUMN intent, DROP COLUMN queue, DROP COLUMN score, DROP COLUMN alternatives,
            DROP COLUMN model_version, DROP COLUMN reviewed_intent, DROP COLUMN reviewed_at;
    END IF;
END $$;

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

-- Older dashboards received individual column privileges on the ticket table.
REVOKE SELECT (created_at) ON public.tickets FROM grafana_reader;
GRANT SELECT (created_at, status, processed_at, intent, queue, assigned_queue, reviewed_intent, reviewed_at)
    ON public.ticket_routes TO grafana_reader;

-- Leave historical outbox entries intact on upgrade.
