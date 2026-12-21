ALTER TABLE investigation_tool_calls DROP CONSTRAINT investigation_tool_calls_tool_name_check;
ALTER TABLE investigation_tool_calls ADD CONSTRAINT investigation_tool_calls_tool_name_check
    CHECK (tool_name IN ('prometheus_discover','prometheus_query','prometheus_read_evidence','loki_discover','loki_query','loki_read_evidence','tempo_discover','tempo_search','tempo_read_trace','tempo_read_evidence','tcp_tls_check','http_health_check'));

CREATE TABLE http_health_authorizations (
    id uuid PRIMARY KEY,
    investigation_id uuid NOT NULL REFERENCES investigations(id) ON DELETE CASCADE,
    spec jsonb NOT NULL,
    fingerprint text NOT NULL CHECK (fingerprint ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz,
    CHECK (jsonb_typeof(spec) = 'object'),
    CHECK (spec->>'fingerprint' = fingerprint),
    CHECK (spec ?& ARRAY['purpose','method','scheme','host','port','path','parameters','execution_view','credential_ref','fingerprint']),
    CHECK (spec->>'method' IN ('GET','HEAD')),
    CHECK (spec->>'scheme' IN ('http','https')),
    CHECK (spec->>'execution_view' = 'worker'),
    CHECK (jsonb_typeof(spec->'parameters') = 'array')
);
CREATE INDEX http_health_authorizations_scope ON http_health_authorizations(investigation_id, created_at, id);

CREATE FUNCTION reject_http_health_spec_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.id IS DISTINCT FROM OLD.id
       OR NEW.investigation_id IS DISTINCT FROM OLD.investigation_id
       OR NEW.spec IS DISTINCT FROM OLD.spec
       OR NEW.fingerprint IS DISTINCT FROM OLD.fingerprint
       OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
        RAISE EXCEPTION 'HTTP health approval specification is immutable';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER http_health_spec_immutable
    BEFORE UPDATE ON http_health_authorizations
    FOR EACH ROW EXECUTE FUNCTION reject_http_health_spec_mutation();
