-- Durable user supplements linked to an open investigation, without creating turns.
ALTER TABLE messages ADD COLUMN investigation_id uuid REFERENCES investigations(id);
CREATE TABLE investigation_supplements (
    conversation_id uuid NOT NULL REFERENCES conversations(id),
    submission_id uuid NOT NULL,
    fingerprint text NOT NULL,
    user_message_id uuid NOT NULL UNIQUE REFERENCES messages(id),
    investigation_id uuid NOT NULL REFERENCES investigations(id),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(conversation_id,submission_id)
);
UPDATE faultlens_schema_version SET version=9;
