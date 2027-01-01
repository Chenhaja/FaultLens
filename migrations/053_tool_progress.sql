-- Independent display state, never derived from the intent WAL or tool payloads.
CREATE TABLE tool_progress (
    id uuid NOT NULL UNIQUE,
    conversation_id uuid NOT NULL,
    turn_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    assistant_step_seq integer NOT NULL CHECK (assistant_step_seq >= 0),
    call_index integer NOT NULL CHECK (call_index >= 0),
    -- Kept only for the existing Investigation tool metadata DTO.
    model_turn integer NOT NULL CHECK (model_turn > 0),
    tool_name text NOT NULL,
    status text NOT NULL CHECK (status IN ('running','completed','failed','unknown','not_executed')),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (turn_id, attempt_id, assistant_step_seq, call_index),
    FOREIGN KEY (conversation_id, turn_id) REFERENCES turns(conversation_id,id) ON DELETE CASCADE
);
