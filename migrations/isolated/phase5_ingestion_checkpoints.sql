-- Isolated PostgreSQL ingestion checkpoints. Apply only to the local test database.

CREATE TABLE IF NOT EXISTS public.ingestion_checkpoints (
    database_identity text NOT NULL,
    environment_id text NOT NULL,
    source_type text NOT NULL CHECK (source_type IN ('test', 'live', 'historical')),
    raw_file_id bigint NOT NULL REFERENCES public.raw_files(id) ON DELETE CASCADE,
    file_hash text NOT NULL CHECK (length(file_hash) = 64),
    parser_version text NOT NULL,
    last_committed_row bigint NOT NULL CHECK (last_committed_row >= 0),
    inserted_readings bigint NOT NULL CHECK (inserted_readings >= 0),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (
        database_identity,
        environment_id,
        source_type,
        raw_file_id,
        file_hash,
        parser_version
    )
);
