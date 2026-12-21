-- Prometheus 受控工具调用、合规证据快照与报告引用。
CREATE TABLE investigation_tool_calls (
    id uuid PRIMARY KEY,
    investigation_id uuid NOT NULL REFERENCES investigations(id),
    call_id text NOT NULL,
    tool_name text NOT NULL CHECK (tool_name IN ('prometheus_discover','prometheus_query','prometheus_read_evidence')),
    arguments jsonb NOT NULL,
    status text NOT NULL CHECK (status IN ('succeeded','failed','cancelled')),
    result jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(investigation_id, call_id),
    UNIQUE(investigation_id, id)
);
ALTER TABLE investigation_tool_calls ADD COLUMN model_round integer NOT NULL DEFAULT 1 CHECK (model_round > 0);
ALTER TABLE investigation_tool_calls DROP CONSTRAINT investigation_tool_calls_investigation_id_call_id_key;
ALTER TABLE investigation_tool_calls ADD CONSTRAINT investigation_tool_calls_round_call_key UNIQUE(investigation_id, model_round, call_id);
CREATE TABLE investigation_evidence (
    id uuid PRIMARY KEY,
    investigation_id uuid NOT NULL REFERENCES investigations(id),
    tool_call_id uuid NOT NULL REFERENCES investigation_tool_calls(id),
    source text NOT NULL,
    target text NOT NULL,
    observed_at timestamptz,
    executed_at timestamptz NOT NULL DEFAULT now(),
    query text,
    unit text,
    completeness text NOT NULL CHECK (completeness IN ('complete','partial','empty','failed')),
    value jsonb NOT NULL,
    warnings jsonb NOT NULL DEFAULT '[]'::jsonb,
    sensitive_processed boolean NOT NULL DEFAULT false,
    UNIQUE(investigation_id,id)
);
ALTER TABLE investigation_evidence ADD COLUMN observed_start timestamptz;
ALTER TABLE investigation_evidence ADD COLUMN observed_end timestamptz;
ALTER TABLE investigation_evidence ADD COLUMN step_seconds double precision;
ALTER TABLE investigation_evidence ADD COLUMN query_duration_ms double precision;
ALTER TABLE investigation_evidence ADD CONSTRAINT investigation_evidence_call_ownership_fk
    FOREIGN KEY(investigation_id,tool_call_id) REFERENCES investigation_tool_calls(investigation_id,id);
CREATE INDEX investigation_evidence_investigation_time ON investigation_evidence(investigation_id,executed_at,id);
CREATE FUNCTION tool_call_changed() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE parent_conversation uuid;
BEGIN
    SELECT conversation_id INTO parent_conversation FROM investigations WHERE id=NEW.investigation_id;
    IF parent_conversation IS NOT NULL THEN
        PERFORM record_change('conversation',parent_conversation,'investigation.tool_call',NEW.id);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER tool_call_changed AFTER INSERT OR UPDATE ON investigation_tool_calls
    FOR EACH ROW EXECUTE FUNCTION tool_call_changed();
CREATE FUNCTION evidence_changed() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE parent_conversation uuid;
BEGIN
    SELECT conversation_id INTO parent_conversation FROM investigations WHERE id=NEW.investigation_id;
    IF parent_conversation IS NOT NULL THEN
        PERFORM record_change('conversation',parent_conversation,'investigation.evidence',NEW.id);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER evidence_changed AFTER INSERT ON investigation_evidence
    FOR EACH ROW EXECUTE FUNCTION evidence_changed();
UPDATE faultlens_schema_version SET version=6;
