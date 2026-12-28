-- The canonical link is conversation-owned. Keep legacy source-message ownership intact.
ALTER TABLE investigations ADD CONSTRAINT investigations_conversation_id_id_unique
    UNIQUE (conversation_id,id);
ALTER TABLE investigation_turns
    DROP CONSTRAINT investigation_turns_investigation_id_fkey,
    DROP CONSTRAINT investigation_turns_turn_id_fkey,
    ADD CONSTRAINT investigation_turns_investigation_owner_fk
        FOREIGN KEY (conversation_id,investigation_id) REFERENCES investigations(conversation_id,id),
    ADD CONSTRAINT investigation_turns_turn_owner_fk
        FOREIGN KEY (conversation_id,turn_id) REFERENCES turns(conversation_id,id);
ALTER TABLE conversations
    DROP CONSTRAINT conversations_active_investigation_fk,
    ADD CONSTRAINT conversations_active_investigation_owner_fk
        FOREIGN KEY (id,active_investigation_id) REFERENCES investigations(conversation_id,id);

-- Evidence outlives a failed or missing best-effort WAL write. Its logical
-- call identity belongs to the Turn, not to a database row in the WAL.
CREATE TABLE turn_evidence (
    id uuid PRIMARY KEY,
    conversation_id uuid NOT NULL,
    turn_id uuid NOT NULL,
    model_turn integer NOT NULL CHECK (model_turn > 0),
    call_id text NOT NULL CHECK (call_id <> ''),
    source text NOT NULL,
    target text NOT NULL,
    connection_id text,
    observed_at timestamptz,
    observed_start timestamptz,
    observed_end timestamptz,
    executed_at timestamptz NOT NULL DEFAULT now(),
    query text,
    unit text,
    step_seconds double precision,
    query_duration_ms double precision,
    completeness text NOT NULL CHECK (completeness IN ('complete','partial','empty','failed')),
    value jsonb NOT NULL,
    warnings jsonb NOT NULL DEFAULT '[]'::jsonb,
    sensitive_processed boolean NOT NULL DEFAULT false,
    CONSTRAINT turn_evidence_turn_owner_fk
        FOREIGN KEY (conversation_id,turn_id) REFERENCES turns(conversation_id,id)
);
CREATE INDEX turn_evidence_turn_idx ON turn_evidence(conversation_id,turn_id);
