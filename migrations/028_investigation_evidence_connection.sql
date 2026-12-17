ALTER TABLE investigation_evidence ADD COLUMN connection_id text;
UPDATE faultlens_schema_version SET version=28;
