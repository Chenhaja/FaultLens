-- A legacy tool handoff queues an independent investigation without an
-- assistant answer. A formal ReAct handoff can carry an assistant body.
ALTER TABLE turns DROP CONSTRAINT turns_handoff_check;
ALTER TABLE turns ADD CONSTRAINT turns_handoff_check CHECK (
    (status <> 'succeeded' OR (assistant_message_id IS NOT NULL AND response IS NOT NULL))
    AND (assistant_message_id IS NULL OR (status IN ('succeeded','handed_off') AND response IS NOT NULL))
    AND (status <> 'handed_off' OR investigation_id IS NOT NULL)
    AND (investigation_id IS NULL OR status IN ('succeeded','handed_off'))
);
