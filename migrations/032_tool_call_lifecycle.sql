-- Durable lifecycle identity for each model-issued logical tool call.
CREATE TABLE investigation_tool_lifecycle (
    investigation_id uuid NOT NULL REFERENCES investigations(id),
    model_round integer NOT NULL CHECK (model_round > 0),
    call_id text NOT NULL,
    tool_name text NOT NULL,
    arguments jsonb NOT NULL,
    state text NOT NULL CHECK (state IN ('pending','running','completed','failed','unknown')),
    result jsonb,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (investigation_id, model_round, call_id)
);
