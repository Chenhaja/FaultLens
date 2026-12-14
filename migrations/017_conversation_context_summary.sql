ALTER TABLE conversations ADD COLUMN context_summary jsonb;
CREATE TABLE investigation_context_originals (
    investigation_id uuid NOT NULL REFERENCES investigations(id),
    id text NOT NULL,
    message jsonb NOT NULL,
    PRIMARY KEY (investigation_id,id)
);
UPDATE faultlens_schema_version SET version=17;
