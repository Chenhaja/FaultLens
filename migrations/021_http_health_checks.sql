CREATE TABLE http_health_checks (
    id uuid PRIMARY KEY,
    investigation_id uuid NOT NULL REFERENCES investigations(id) ON DELETE CASCADE,
    authorization_id uuid NOT NULL REFERENCES http_health_authorizations(id),
    model_round integer NOT NULL CHECK (model_round > 0),
    call_id text NOT NULL,
    arguments jsonb NOT NULL,
    fingerprint text NOT NULL CHECK (fingerprint ~ '^[0-9a-f]{64}$'),
    status text NOT NULL CHECK (status IN ('running','succeeded','failed','denied','unknown')),
    result jsonb,
    worker_run_id uuid NOT NULL REFERENCES worker_runs(id),
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    UNIQUE (investigation_id, model_round, call_id)
);
CREATE INDEX http_health_checks_scope ON http_health_checks(investigation_id, created_at);
