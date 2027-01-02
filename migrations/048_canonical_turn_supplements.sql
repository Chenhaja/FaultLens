-- A narrow, claim-owned input window. It exists only during the first normal
-- request of an eligible continuation and is not a Turn/Investigation link.
CREATE TABLE turn_supplement_windows (
    conversation_id uuid PRIMARY KEY,
    turn_id uuid NOT NULL,
    investigation_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    worker_run_id uuid NOT NULL REFERENCES worker_runs(id),
    FOREIGN KEY (conversation_id, turn_id) REFERENCES turns(conversation_id, id),
    FOREIGN KEY (conversation_id, investigation_id) REFERENCES investigations(conversation_id, id)
);

ALTER TABLE investigation_supplements
    ADD COLUMN turn_id uuid,
    ADD COLUMN turn_attempt_id uuid,
    ADD COLUMN inclusion_response jsonb,
    ADD FOREIGN KEY (conversation_id, turn_id) REFERENCES turns(conversation_id, id),
    ADD CHECK ((turn_id IS NULL) = (turn_attempt_id IS NULL)),
    ADD CHECK (turn_id IS NULL OR (
        (status = 'included') = (inclusion_response IS NOT NULL AND inclusion_model_round IS NOT NULL)
        AND (status IN ('in_flight', 'included')) = (request_id IS NOT NULL)
        AND (status = 'not_included') = (status_reason IS NOT NULL)
    ));
CREATE UNIQUE INDEX canonical_supplement_per_turn ON investigation_supplements(conversation_id, turn_id)
    WHERE turn_id IS NOT NULL;

-- Emit only visible state, not the private window or in-flight request binding.
CREATE FUNCTION canonical_supplement_changed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM record_change('conversation', NEW.conversation_id, TG_ARGV[0], NEW.user_message_id);
    RETURN NEW;
END $$;
CREATE TRIGGER canonical_supplement_created AFTER INSERT ON investigation_supplements
    FOR EACH ROW WHEN (NEW.turn_id IS NOT NULL)
    EXECUTE FUNCTION canonical_supplement_changed('supplement.created');
CREATE TRIGGER canonical_supplement_settled AFTER UPDATE OF status ON investigation_supplements
    FOR EACH ROW WHEN (NEW.turn_id IS NOT NULL AND OLD.status IS DISTINCT FROM NEW.status
                       AND NEW.status IN ('included', 'not_included'))
    EXECUTE FUNCTION canonical_supplement_changed('supplement.updated');

-- Cover normal delivery, cancellation, unexpected Worker failure, and the
-- supervisor's exit/requeue paths in the same transaction as the Turn change.
CREATE FUNCTION close_turn_supplement_window() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM turn_supplement_windows WHERE conversation_id=OLD.conversation_id AND turn_id=OLD.id;
    IF NEW.status IN ('succeeded', 'handed_off') AND EXISTS (
        SELECT 1 FROM investigation_supplements WHERE conversation_id=OLD.conversation_id AND turn_id=OLD.id
          AND status IN ('pending', 'in_flight')
    ) THEN
        RAISE EXCEPTION 'Cannot deliver a Turn with an unresolved Investigation Supplement';
    END IF;
    UPDATE investigation_supplements
    SET status='not_included', request_id=NULL, status_reason=CASE
        WHEN NEW.status IN ('cancelling', 'cancelled') THEN 'turn_cancelled'
        WHEN NEW.status='queued' THEN 'execution_interrupted'
        ELSE COALESCE(NULLIF(NEW.error_code, ''), 'turn_failed') END
    WHERE conversation_id=OLD.conversation_id AND turn_id=OLD.id AND status IN ('pending', 'in_flight');
    RETURN NEW;
END $$;
CREATE TRIGGER close_turn_supplement_window AFTER UPDATE OF status ON turns
    FOR EACH ROW WHEN (OLD.status='running' AND NEW.status IS DISTINCT FROM OLD.status)
    EXECUTE FUNCTION close_turn_supplement_window();
