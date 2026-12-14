ALTER TABLE investigation_tool_calls DROP CONSTRAINT investigation_tool_calls_tool_name_check;
ALTER TABLE investigation_tool_calls ADD CONSTRAINT investigation_tool_calls_tool_name_check CHECK (tool_name IN ('prometheus_discover','prometheus_query','prometheus_read_evidence','loki_discover','loki_query','loki_read_evidence','tempo_discover','tempo_search','tempo_read_trace','tempo_read_evidence','tcp_tls_check'));
CREATE TABLE tcp_tls_authorizations (
    id uuid PRIMARY KEY,
    investigation_id uuid NOT NULL REFERENCES investigations(id) ON DELETE CASCADE,
    host text NOT NULL,
    port integer NOT NULL CHECK (port BETWEEN 1 AND 65535),
    tls boolean NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz,
    CHECK (host <> '')
);
CREATE INDEX tcp_tls_authorizations_scope ON tcp_tls_authorizations(investigation_id, host, port);
CREATE TABLE tcp_tls_checks (
    id uuid PRIMARY KEY,
    investigation_id uuid NOT NULL REFERENCES investigations(id) ON DELETE CASCADE,
    authorization_id uuid NOT NULL REFERENCES tcp_tls_authorizations(id),
    host text NOT NULL,
    port integer NOT NULL CHECK (port BETWEEN 1 AND 65535),
    status text NOT NULL CHECK (status IN ('running','succeeded','failed','denied')),
    result jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz
);
CREATE INDEX tcp_tls_checks_budget ON tcp_tls_checks(investigation_id, host, port);
