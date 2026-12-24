-- Persist only safe user-facing rationale and result summaries for meaningful tool calls.
ALTER TABLE investigation_tool_lifecycle
    ADD COLUMN rationale text,
    ADD COLUMN observation text,
    ADD COLUMN next_step text,
    ADD COLUMN user_visible boolean NOT NULL DEFAULT false,
    ADD COLUMN created_at timestamptz NOT NULL DEFAULT now(),
    ADD COLUMN completed_at timestamptz;
ALTER TABLE investigation_tool_calls
    ADD COLUMN rationale text,
    ADD COLUMN observation text,
    ADD COLUMN next_step text,
    ADD COLUMN user_visible boolean NOT NULL DEFAULT false;
ALTER TABLE turns
    ADD COLUMN rationale text,
    ADD COLUMN observation text,
    ADD COLUMN next_step text,
    ADD COLUMN user_visible boolean NOT NULL DEFAULT false;
UPDATE faultlens_schema_version SET version=33;
