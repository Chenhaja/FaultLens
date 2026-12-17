-- #47: bounded shared refreshes, independent of diagnosis, with retained evidence.
ALTER TABLE service_mapping_refreshes
    ADD COLUMN trigger text NOT NULL DEFAULT 'investigation'
        CHECK (trigger IN ('manual','scheduled','investigation')),
    ADD COLUMN target text,
    ADD COLUMN observed_start timestamptz,
    ADD COLUMN observed_end timestamptz,
    ADD COLUMN status text NOT NULL DEFAULT 'succeeded'
        CHECK (status IN ('succeeded','partial','failed')),
    ADD COLUMN result jsonb NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN investigation_id uuid REFERENCES investigations(id),
    ADD COLUMN operation_key text;
CREATE UNIQUE INDEX service_refresh_operation ON service_mapping_refreshes(investigation_id,operation_key)
    WHERE investigation_id IS NOT NULL AND operation_key IS NOT NULL;
CREATE INDEX service_refresh_history ON service_mapping_refreshes(scope,target,recorded_at DESC,id);
ALTER TABLE service_mapping_refresh_sources
    DROP CONSTRAINT service_mapping_refresh_sources_status_check,
    DROP CONSTRAINT service_mapping_refresh_sources_check,
    ADD COLUMN connection_id text,
    ADD CONSTRAINT refresh_source_status CHECK (status IN ('succeeded','partial','failed','unavailable')),
    ADD CONSTRAINT refresh_source_error CHECK (
        (status='succeeded' AND error IS NULL) OR (status<>'succeeded' AND error IS NOT NULL));
CREATE TABLE topology_refresh_evidence (
    id uuid PRIMARY KEY,
    refresh_id uuid NOT NULL REFERENCES service_mapping_refreshes(id),
    source text NOT NULL CHECK (source IN ('tempo','prometheus','loki')),
    connection_id text NOT NULL,
    scope text,
    target text,
    query text,
    observed_start timestamptz,
    observed_end timestamptz,
    completeness text NOT NULL,
    value jsonb NOT NULL,
    warnings jsonb NOT NULL,
    sensitive_processed boolean NOT NULL,
    investigation_evidence_id uuid,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX topology_refresh_evidence_run ON topology_refresh_evidence(refresh_id,id);
CREATE TRIGGER topology_refresh_evidence_immutable BEFORE UPDATE OR DELETE ON topology_refresh_evidence
    FOR EACH ROW EXECUTE FUNCTION protect_service_mapping_refresh();
-- A standalone refresh has saved evidence but does not create an investigation.
ALTER TABLE topology_observations ALTER COLUMN investigation_id DROP NOT NULL;
UPDATE faultlens_schema_version SET version=25;
