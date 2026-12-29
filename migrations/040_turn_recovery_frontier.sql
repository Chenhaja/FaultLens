-- One in-flight execution frontier, not a Session checkpoint or a WAL stream.
-- An owning Harness clears it before a later model request can run.
ALTER TABLE turns ADD COLUMN recovery_frontier jsonb;

-- Optional receipt metadata for a bounded, already-sanitized Prometheus query.
-- The existing evidence value supplies the result body; do not duplicate it.
ALTER TABLE turn_evidence ADD COLUMN recovery_receipt jsonb;
