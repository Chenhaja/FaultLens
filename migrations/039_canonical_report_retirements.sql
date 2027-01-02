-- A canonical report is a formal assistant message. Retire its read availability
-- without deleting or rewriting the message, Turn result, or recovery inputs.
CREATE TABLE canonical_report_retirements (
    conversation_id uuid NOT NULL,
    report_id uuid NOT NULL,
    reason text NOT NULL CHECK (reason IN ('expired','capacity')),
    retired_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (conversation_id,report_id),
    FOREIGN KEY (conversation_id,report_id) REFERENCES messages(conversation_id,id)
);
