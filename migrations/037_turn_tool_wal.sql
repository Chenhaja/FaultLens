-- Keep legacy Investigation-owned records and add a disjoint Turn WAL shape.
ALTER TABLE turns ADD CONSTRAINT turns_conversation_id_id_unique UNIQUE (conversation_id, id);

ALTER TABLE investigation_tool_calls
    ALTER COLUMN investigation_id DROP NOT NULL,
    ALTER COLUMN result DROP NOT NULL,
    ALTER COLUMN completed_at DROP NOT NULL,
    DROP CONSTRAINT investigation_tool_calls_status_check,
    ADD COLUMN conversation_id uuid,
    ADD COLUMN turn_id uuid,
    ADD COLUMN model_turn integer,
    ADD COLUMN call_index integer,
    ADD COLUMN assistant_content text,
    ADD CONSTRAINT investigation_tool_calls_turn_fk
        FOREIGN KEY (conversation_id, turn_id) REFERENCES turns (conversation_id, id),
    ADD CONSTRAINT investigation_tool_calls_logical_key
        UNIQUE (conversation_id, turn_id, model_turn, call_id),
    ADD CONSTRAINT investigation_tool_calls_status_check CHECK (
        (investigation_id IS NOT NULL
            AND conversation_id IS NULL AND turn_id IS NULL AND model_turn IS NULL
            AND call_index IS NULL AND assistant_content IS NULL
            AND status IN ('succeeded','failed','cancelled')
            AND result IS NOT NULL AND completed_at IS NOT NULL)
        OR
        (investigation_id IS NULL AND conversation_id IS NOT NULL AND turn_id IS NOT NULL
            AND model_turn IS NOT NULL AND model_turn > 0
            AND call_index IS NOT NULL AND call_index >= 0
            AND (
                (status IN ('pending','running') AND result IS NULL AND completed_at IS NULL)
                OR (status IN ('completed','failed','unknown') AND completed_at IS NOT NULL)
            ))
    );
