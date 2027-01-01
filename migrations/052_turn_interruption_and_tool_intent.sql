-- Keep historical recovery material readable, but stop using it to resume production Turns.
ALTER TABLE turns DROP CONSTRAINT turns_status_check;
ALTER TABLE turns ADD CONSTRAINT turns_status_check CHECK (
    status IN ('queued','running','cancelling','cancelled','succeeded','failed','handed_off','interrupted')
);
ALTER TABLE turns ADD COLUMN input_note jsonb;

CREATE OR REPLACE FUNCTION clear_terminal_turn_recovery_frontier() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.recovery_frontier := NULL;
    RETURN NEW;
END $$;
DROP TRIGGER clear_terminal_turn_recovery_frontier ON turns;
CREATE TRIGGER clear_terminal_turn_recovery_frontier BEFORE UPDATE OF status ON turns
    FOR EACH ROW WHEN (NEW.status IN ('cancelling','cancelled','failed','succeeded','handed_off','interrupted')
                       AND NEW.recovery_frontier IS NOT NULL)
    EXECUTE FUNCTION clear_terminal_turn_recovery_frontier();

-- Production's WAL records intent only. Do not persist raw model tool IDs, arguments,
-- results, or a replay credential. Turn/attempt plus batch ordinals identify the call.
CREATE TABLE tool_calls (
    conversation_id uuid NOT NULL,
    turn_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    assistant_step_seq integer NOT NULL CHECK (assistant_step_seq >= 0),
    call_index integer NOT NULL CHECK (call_index >= 0),
    tool_name text NOT NULL,
    intended_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (turn_id, attempt_id, assistant_step_seq, call_index),
    FOREIGN KEY (conversation_id, turn_id) REFERENCES turns(conversation_id, id) ON DELETE CASCADE
);
