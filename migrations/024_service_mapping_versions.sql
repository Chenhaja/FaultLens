-- Append-only source-specific mapping versions and bounded refresh history.
CREATE TABLE service_mapping_versions (
    id uuid PRIMARY KEY,
    service text NOT NULL CHECK (length(btrim(service)) > 0),
    connection_id text NOT NULL CHECK (length(btrim(connection_id)) > 0),
    scope text,
    source text NOT NULL CHECK (length(btrim(source)) > 0),
    query_identifier text NOT NULL CHECK (length(btrim(query_identifier)) > 0),
    status text NOT NULL CHECK (status IN ('candidate','verified')),
    evidence_id uuid,
    evidence_source text,
    evidence_target text,
    evidence_scope text,
    evidence_investigation_id uuid,
    observed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    uncertainty text NOT NULL CHECK (length(btrim(uncertainty)) > 0),
    version integer NOT NULL CHECK (version > 0),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (status <> 'verified' OR (evidence_id IS NOT NULL AND evidence_source=source AND evidence_scope IS NOT DISTINCT FROM scope AND evidence_investigation_id IS NOT NULL AND length(btrim(evidence_target)) > 0))
);
CREATE INDEX service_mapping_lookup ON service_mapping_versions(connection_id,scope,service,version);
CREATE INDEX service_mapping_evidence ON service_mapping_versions(evidence_id) WHERE evidence_id IS NOT NULL;
CREATE FUNCTION protect_service_mapping_version() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'service mappings are append-only' USING ERRCODE = '23514'; END $$;
CREATE TRIGGER service_mapping_version_immutable BEFORE UPDATE OR DELETE ON service_mapping_versions FOR EACH ROW EXECUTE FUNCTION protect_service_mapping_version();
CREATE TABLE service_mapping_refreshes (
    id uuid PRIMARY KEY,
    connection_id text NOT NULL,
    scope text,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE service_mapping_refresh_sources (
    refresh_id uuid NOT NULL REFERENCES service_mapping_refreshes(id),
    source text NOT NULL CHECK (length(btrim(source)) > 0),
    status text NOT NULL CHECK (status IN ('succeeded','failed')),
    error text,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(refresh_id,source),
    CHECK ((status='failed' AND error IS NOT NULL) OR (status='succeeded' AND error IS NULL))
);
CREATE FUNCTION protect_service_mapping_refresh() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'service refresh history is append-only' USING ERRCODE = '23514'; END $$;
CREATE TRIGGER service_mapping_refresh_immutable BEFORE UPDATE OR DELETE ON service_mapping_refreshes FOR EACH ROW EXECUTE FUNCTION protect_service_mapping_refresh();
CREATE TRIGGER service_mapping_refresh_source_immutable BEFORE UPDATE OR DELETE ON service_mapping_refresh_sources FOR EACH ROW EXECUTE FUNCTION protect_service_mapping_refresh();
UPDATE faultlens_schema_version SET version=24;
