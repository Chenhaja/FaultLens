-- Legacy unkeyed checks remain budget entries; never infer that an unknown owner died.
ALTER TABLE tcp_tls_checks
    ADD COLUMN model_round integer CHECK (model_round >= 1),
    ADD COLUMN call_id text CHECK (call_id <> ''),
    ADD COLUMN arguments jsonb,
    ADD COLUMN worker_run_id uuid REFERENCES worker_runs(id),
    ADD CONSTRAINT tcp_tls_checks_logical_call UNIQUE (investigation_id, model_round, call_id),
    ADD CONSTRAINT tcp_tls_checks_call_identity CHECK (
        (model_round IS NULL AND call_id IS NULL AND arguments IS NULL AND worker_run_id IS NULL)
        OR (model_round IS NOT NULL AND call_id IS NOT NULL AND arguments IS NOT NULL AND worker_run_id IS NOT NULL)
    );
ALTER TABLE tcp_tls_checks DROP CONSTRAINT tcp_tls_checks_status_check;
ALTER TABLE tcp_tls_checks ADD CONSTRAINT tcp_tls_checks_status_check
    CHECK (status IN ('running','succeeded','failed','denied','unknown'));
