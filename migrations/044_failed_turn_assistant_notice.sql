-- A failed report compensation may deliver an assistant notice, not a report.
-- Preserve the existing contracts for ordinary answers and both handoff forms.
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
    AND (status <> 'handed_off' OR investigation_id IS NOT NULL)
    AND (investigation_id IS NULL OR status IN ('succeeded','handed_off'))
);
