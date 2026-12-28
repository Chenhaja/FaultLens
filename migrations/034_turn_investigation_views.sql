-- Materialize user-facing investigations only when a ReAct Turn is delivered.
ALTER TABLE conversations ADD COLUMN active_investigation_id uuid;
ALTER TABLE investigations ALTER COLUMN request_id DROP NOT NULL;
ALTER TABLE investigations ALTER COLUMN request_fingerprint DROP NOT NULL;
ALTER TABLE investigations ALTER COLUMN job_id DROP NOT NULL;
ALTER TABLE investigations DROP CONSTRAINT investigations_source_turn_id_key;
ALTER TABLE investigations ADD COLUMN display_name text;
ALTER TABLE investigations DROP CONSTRAINT investigations_check;
ALTER TABLE investigations DROP CONSTRAINT investigations_check1;
ALTER TABLE investigations ADD CONSTRAINT investigations_source_pair_check CHECK ((conversation_id IS NULL) = (source_message_id IS NULL));
ALTER TABLE investigations ADD CONSTRAINT investigations_source_turn_pair_check CHECK ((conversation_id IS NULL) = (source_turn_id IS NULL));
ALTER TABLE investigations DROP CONSTRAINT investigations_status_check;
ALTER TABLE investigations ADD CONSTRAINT investigations_status_check CHECK (status IN (
    'queued','running','waiting_user','recovering','cancelling',
    'completed_conclusive','completed_inconclusive','failed','cancelled',
    'completed'
));
CREATE TABLE investigation_turns (
    investigation_id uuid NOT NULL REFERENCES investigations(id),
    turn_id uuid NOT NULL UNIQUE REFERENCES turns(id),
    conversation_id uuid NOT NULL REFERENCES conversations(id),
    result_type text NOT NULL CHECK (result_type IN ('report','handoff','failed')),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (investigation_id, turn_id)
);
ALTER TABLE conversations ADD CONSTRAINT conversations_active_investigation_fk
    FOREIGN KEY (active_investigation_id) REFERENCES investigations(id);
UPDATE faultlens_schema_version SET version=34;
