-- Do not import investigation-scoped approvals into the broader conversation scope.
CREATE TABLE conversation_tcp_tls_authorizations (
    id uuid PRIMARY KEY,
    conversation_id uuid NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
    host text NOT NULL CHECK (char_length(host) BETWEEN 1 AND 253),
    port integer NOT NULL CHECK (port BETWEEN 1 AND 65535),
    tls boolean NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz
);
CREATE INDEX conversation_tcp_tls_authorizations_scope
    ON conversation_tcp_tls_authorizations(conversation_id, created_at, id);

CREATE TABLE conversation_http_health_authorizations (
    id uuid PRIMARY KEY,
    conversation_id uuid NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
    spec jsonb NOT NULL,
    fingerprint text NOT NULL CHECK (fingerprint ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz,
    CHECK (jsonb_typeof(spec) = 'object'),
    CHECK (spec ?& ARRAY['purpose','method','scheme','host','port','path','parameters','execution_view','credential_ref','fingerprint']),
    CHECK ((spec->>'fingerprint' = fingerprint) IS TRUE),
    CHECK ((spec->>'method' IN ('GET','HEAD')) IS TRUE),
    CHECK ((spec->>'scheme' IN ('http','https')) IS TRUE),
    CHECK ((spec->>'execution_view' = 'worker') IS TRUE),
    CHECK (jsonb_typeof(spec->'parameters') = 'array')
);
CREATE INDEX conversation_http_health_authorizations_scope
    ON conversation_http_health_authorizations(conversation_id, created_at, id);

CREATE FUNCTION protect_conversation_probe_authorization() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (to_jsonb(NEW) - 'revoked_at') IS DISTINCT FROM (to_jsonb(OLD) - 'revoked_at')
       OR (OLD.revoked_at IS NOT NULL AND NEW.revoked_at IS DISTINCT FROM OLD.revoked_at) THEN
        RAISE EXCEPTION 'Conversation probe approval is immutable except for initial revocation';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER conversation_tcp_tls_authorization_immutable
    BEFORE UPDATE ON conversation_tcp_tls_authorizations
    FOR EACH ROW EXECUTE FUNCTION protect_conversation_probe_authorization();
CREATE TRIGGER conversation_http_health_authorization_immutable
    BEFORE UPDATE ON conversation_http_health_authorizations
    FOR EACH ROW EXECUTE FUNCTION protect_conversation_probe_authorization();
