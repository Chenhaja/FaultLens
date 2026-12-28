-- Persist latest ReAct Turn messages at delivery and track recovery generations.
ALTER TABLE turns
    ADD COLUMN turn_checkpoint jsonb,
    ADD COLUMN model_turn integer NOT NULL DEFAULT 0 CHECK (model_turn >= 0);
UPDATE turns SET turn_checkpoint = '[]'::jsonb WHERE turn_checkpoint IS NULL;

-- Investigation-local turns retain the same ReAct identity across worker recovery.
ALTER TABLE investigations
    ADD COLUMN turn_id uuid,
    ADD COLUMN turn_checkpoint jsonb,
    ADD COLUMN model_turn integer NOT NULL DEFAULT 0 CHECK (model_turn >= 0);
UPDATE investigations SET turn_id = id WHERE turn_id IS NULL;
ALTER TABLE investigations ALTER COLUMN turn_id SET NOT NULL;
ALTER TABLE investigations ADD CONSTRAINT investigations_turn_id_unique UNIQUE(turn_id);

-- A delivered report/handoff keeps its assistant timeline message while the
-- investigation ownership is represented by status='handed_off'. Migration
-- 034's original equivalence rejected that valid combination because it also
-- required every handed-off Turn to have no assistant response.
ALTER TABLE turns DROP CONSTRAINT turns_handoff_check;
ALTER TABLE turns ADD CONSTRAINT turns_handoff_check CHECK (
    (status IN ('succeeded','handed_off')) = (assistant_message_id IS NOT NULL AND response IS NOT NULL)
    AND (status <> 'handed_off' OR investigation_id IS NOT NULL)
    AND (investigation_id IS NULL OR status IN ('succeeded','handed_off'))
) NOT VALID; -- 036 replaces and validates this check, including legacy bodyless handoffs.

UPDATE faultlens_schema_version SET version=35;
