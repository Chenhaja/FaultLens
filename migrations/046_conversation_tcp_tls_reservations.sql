-- The durable probe ledger is independent of best-effort Tool WAL and legacy grants.
ALTER TABLE conversation_tcp_tls_authorizations ADD CONSTRAINT conversation_tcp_tls_exact_grant
    UNIQUE (conversation_id, id, host, port, tls);

CREATE TABLE conversation_tcp_tls_reservations (
    id uuid PRIMARY KEY,
    conversation_id uuid NOT NULL,
    turn_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    worker_run_id uuid NOT NULL REFERENCES worker_runs(id),
    model_turn integer NOT NULL CHECK (model_turn > 0),
    call_id text NOT NULL CHECK (char_length(call_id) BETWEEN 1 AND 256),
    call_index integer NOT NULL CHECK (call_index >= 0),
    authorization_id uuid NOT NULL,
    requested_host text NOT NULL CHECK (char_length(requested_host) BETWEEN 1 AND 253),
    host text NOT NULL,
    port integer NOT NULL,
    tls boolean NOT NULL,
    state text NOT NULL DEFAULT 'reserved',
    reserved_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL CHECK (expires_at > reserved_at),
    started_at timestamptz,
    result jsonb,
    CHECK ((started_at IS NOT NULL) = (state IN ('started','unknown','completed'))),
    UNIQUE (conversation_id, turn_id, model_turn, call_id),
    UNIQUE (conversation_id, turn_id, model_turn, call_index),
    FOREIGN KEY (conversation_id, turn_id) REFERENCES turns(conversation_id, id),
    FOREIGN KEY (conversation_id, authorization_id, host, port, tls)
        REFERENCES conversation_tcp_tls_authorizations(conversation_id, id, host, port, tls),
    CHECK ((state IN ('reserved','started','stopped','unknown') AND result IS NULL)
        OR (state = 'completed' AND result IS NOT NULL AND jsonb_typeof(result) = 'object'))
);
