-- Formal Turn results own their kind. Keep historical linked kinds readable
-- without copying, rewriting, or backfilling them into old Turns.
ALTER TABLE turns ADD COLUMN result_type text CONSTRAINT turns_formal_result_kind_check CHECK (
    result_type IS NULL
    OR (result_type = 'answer' AND status = 'succeeded')
    OR (result_type IN ('report','handoff') AND status IN ('succeeded','handed_off'))
    OR (result_type = 'error' AND status = 'failed')
);
ALTER TABLE investigation_turns ALTER COLUMN result_type DROP NOT NULL;

-- Old handed-off Turns still require their legacy ownership pointer. New
-- formal Turns use the same public status and a separate membership row.
ALTER TABLE turns DROP CONSTRAINT turns_handoff_check;
ALTER TABLE turns ADD CONSTRAINT turns_handoff_check CHECK (
    (status <> 'succeeded' OR (assistant_message_id IS NOT NULL AND response IS NOT NULL))
    AND (assistant_message_id IS NULL OR (
        response IS NOT NULL AND (
            status IN ('succeeded','handed_off')
            OR (status = 'failed' AND response->>'status' IS NOT DISTINCT FROM 'failed'
                AND response->>'report' IS NULL)
        )
    ))
    AND (status <> 'handed_off' OR investigation_id IS NOT NULL
         OR (result_type IS NOT NULL AND result_type IN ('report','handoff') AND assistant_message_id IS NOT NULL))
    AND (investigation_id IS NULL OR (result_type IS NULL AND status IN ('succeeded','handed_off')))
);
