-- A Turn may settle many supplements, but may not have two unresolved inputs.
DROP INDEX canonical_supplement_per_turn;
CREATE UNIQUE INDEX canonical_unresolved_supplement_per_turn
    ON investigation_supplements(conversation_id, turn_id)
    WHERE turn_id IS NOT NULL AND status IN ('pending', 'in_flight');
UPDATE faultlens_schema_version SET version=49;
