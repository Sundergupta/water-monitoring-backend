-- Isolated PostgreSQL queue/outbox only.

CREATE TABLE IF NOT EXISTS public.ingestion_outbox (
    id bigserial PRIMARY KEY,
    message_id uuid NOT NULL UNIQUE,
    dedupe_key text NOT NULL UNIQUE,
    payload jsonb NOT NULL,
    state text NOT NULL
        CHECK (state IN ('ready','processing','done','dead_letter')),
    attempts integer NOT NULL DEFAULT 0,
    available_at timestamptz NOT NULL DEFAULT now(),
    lease_owner text,
    lease_token uuid,
    lease_until timestamptz,
    error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ingestion_outbox_ready_idx
    ON public.ingestion_outbox (state, available_at, id);
