CREATE TABLE investigation_evidence_retired (
    id uuid PRIMARY KEY,
    investigation_id uuid NOT NULL REFERENCES investigations(id),
    expired_at timestamptz NOT NULL DEFAULT now(),
    reason text NOT NULL CHECK (reason IN ('expired','capacity'))
);
CREATE INDEX investigation_evidence_retired_investigation_idx
    ON investigation_evidence_retired(investigation_id, expired_at, id);
CREATE TABLE investigation_reports_retired (
    id uuid PRIMARY KEY,
    investigation_id uuid NOT NULL REFERENCES investigations(id),
    expired_at timestamptz NOT NULL DEFAULT now(),
    reason text NOT NULL CHECK (reason IN ('expired','capacity'))
);
CREATE INDEX investigation_reports_retired_investigation_idx
    ON investigation_reports_retired(investigation_id, expired_at, id);
CREATE OR REPLACE FUNCTION protect_investigation_report() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' AND current_setting('faultlens.retention_cleanup', true) = 'on' THEN
        RETURN OLD;
    END IF;
    RAISE EXCEPTION 'investigation reports are immutable' USING ERRCODE = '23514';
END $$;
UPDATE faultlens_schema_version SET version=15;
