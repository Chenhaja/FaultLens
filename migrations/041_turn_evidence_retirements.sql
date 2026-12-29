-- Retire model access without rewriting existing snapshots, checkpoints or WAL.
CREATE TABLE turn_evidence_retired (
    id uuid PRIMARY KEY REFERENCES turn_evidence(id),
    reason text NOT NULL CHECK (reason IN ('expired', 'capacity')),
    retired_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
