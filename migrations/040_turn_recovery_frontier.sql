-- One in-flight execution frontier, not a Session checkpoint or a WAL stream.
-- An owning Harness clears it before a later model request can run.
-- The proof is internal and must not emit public Turn events on each write.
ALTER TABLE turns ADD COLUMN recovery_frontier jsonb;

CREATE FUNCTION clear_terminal_turn_recovery_frontier() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.recovery_frontier := NULL;
    RETURN NEW;
END $$;
CREATE TRIGGER clear_terminal_turn_recovery_frontier BEFORE UPDATE OF status ON turns
    FOR EACH ROW WHEN (NEW.status IN ('cancelling','cancelled','failed','succeeded','handed_off')
                       AND NEW.recovery_frontier IS NOT NULL)
    EXECUTE FUNCTION clear_terminal_turn_recovery_frontier();

-- Do not wake session consumers for internal proof creation/clearing alone.
-- Preserve the existing notification for all other Turn updates.
CREATE OR REPLACE FUNCTION conversation_changed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_TABLE_NAME = 'turns' AND TG_OP = 'UPDATE' THEN
        IF NEW.recovery_frontier IS DISTINCT FROM OLD.recovery_frontier
           AND (to_jsonb(NEW) - 'recovery_frontier') = (to_jsonb(OLD) - 'recovery_frontier') THEN
            RETURN NEW;
        END IF;
    END IF;
    PERFORM record_change('conversation',NEW.conversation_id,TG_ARGV[0],NEW.id);
    RETURN NEW;
END $$;

-- Optional receipt metadata for a bounded, already-sanitized Prometheus query.
-- The existing evidence value supplies the result body; do not duplicate it.
ALTER TABLE turn_evidence ADD COLUMN recovery_receipt jsonb;
