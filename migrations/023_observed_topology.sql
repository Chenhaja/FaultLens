-- Append-only, evidence-backed observations; missing relationships remain unknown.
CREATE TABLE topology_observations (
    id uuid PRIMARY KEY,
    evidence_id uuid NOT NULL,
    investigation_id uuid NOT NULL REFERENCES investigations(id),
    connection_id text NOT NULL,
    scope text,
    source text NOT NULL CHECK (source = 'tempo'),
    trace_id text NOT NULL,
    observed_start timestamptz,
    observed_end timestamptz,
    completeness text NOT NULL,
    trigger text NOT NULL CHECK (trigger IN ('investigation','scheduled','manual')),
    reason text NOT NULL,
    edges jsonb NOT NULL,
    limitations jsonb NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX topology_observations_scope_time ON topology_observations(connection_id,scope,recorded_at,id);
CREATE FUNCTION protect_topology_observation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'topology observations are immutable' USING ERRCODE = '23514';
END $$;
CREATE TRIGGER topology_observation_immutable BEFORE UPDATE OR DELETE ON topology_observations
    FOR EACH ROW EXECUTE FUNCTION protect_topology_observation();
UPDATE faultlens_schema_version SET version=23;
