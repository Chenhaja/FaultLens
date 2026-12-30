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

-- Upgrade legacy checkpoints written before lifecycle rows existed. Invalid
-- argument JSON is intentionally represented as an empty object; the worker's
-- shared admission boundary will produce the safe failure envelope on resume.
DO $$
DECLARE
    pending record;
    call_item jsonb;
    parsed_arguments jsonb;
BEGIN
    FOR pending IN
        SELECT id AS investigation_id, model_round, pending_tool_call
        FROM investigations
        WHERE pending_tool_call IS NOT NULL
          AND jsonb_typeof(pending_tool_call->'tool_calls') = 'array'
    LOOP
        FOR call_item IN
            SELECT value FROM jsonb_array_elements(pending.pending_tool_call->'tool_calls')
        LOOP
            BEGIN
                parsed_arguments := COALESCE(call_item->'function'->>'arguments', '{}')::jsonb;
                IF jsonb_typeof(parsed_arguments) <> 'object' THEN
                    parsed_arguments := '{}'::jsonb;
                END IF;
            EXCEPTION WHEN others THEN
                parsed_arguments := '{}'::jsonb;
            END;
            IF NULLIF(call_item->>'id', '') IS NOT NULL THEN
                INSERT INTO investigation_tool_lifecycle(
                    investigation_id, model_round, call_id, tool_name,
                    arguments, state
                ) VALUES (
                    pending.investigation_id,
                    pending.model_round,
                    call_item->>'id',
                    COALESCE(NULLIF(call_item->'function'->>'name', ''), 'unknown'),
                    parsed_arguments,
                    'pending'
                ) ON CONFLICT (investigation_id, model_round, call_id) DO NOTHING;
            END IF;
        END LOOP;
    END LOOP;
END $$;
