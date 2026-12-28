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

UPDATE faultlens_schema_version SET version=35;
