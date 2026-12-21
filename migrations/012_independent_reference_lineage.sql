-- Independent investigations have no conversation message as their lineage source.
ALTER TABLE investigation_reference_lineage
    ALTER COLUMN source_message_id DROP NOT NULL;
UPDATE faultlens_schema_version SET version=12;
