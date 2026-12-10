-- Cross-session references remain message-owned and never change investigation state.
CREATE TABLE message_investigation_references (
    message_id uuid NOT NULL REFERENCES messages(id) ON DELETE RESTRICT,
    conversation_id uuid NOT NULL REFERENCES conversations(id) ON DELETE RESTRICT,
    investigation_id uuid NOT NULL REFERENCES investigations(id) ON DELETE RESTRICT,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (message_id, investigation_id),
    FOREIGN KEY (conversation_id, message_id) REFERENCES messages(conversation_id, id) ON DELETE RESTRICT
);
CREATE INDEX message_investigation_references_investigation_idx
    ON message_investigation_references(investigation_id);
CREATE TABLE investigation_reference_lineage (
    investigation_id uuid NOT NULL REFERENCES investigations(id) ON DELETE RESTRICT,
    referenced_investigation_id uuid NOT NULL REFERENCES investigations(id) ON DELETE RESTRICT,
    source_message_id uuid NOT NULL REFERENCES messages(id) ON DELETE RESTRICT,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (investigation_id, referenced_investigation_id),
    CHECK (investigation_id <> referenced_investigation_id)
);
CREATE FUNCTION protect_investigation_report() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'investigation reports are immutable' USING ERRCODE = '23514';
END $$;
CREATE TRIGGER investigation_report_immutable
    BEFORE UPDATE OR DELETE ON investigation_reports
    FOR EACH ROW EXECUTE FUNCTION protect_investigation_report();
UPDATE faultlens_schema_version SET version=10;
