ALTER TABLE conversations
    ADD COLUMN next_turn_seq bigint NOT NULL DEFAULT 1,
    ADD COLUMN include_history_transcript boolean NOT NULL DEFAULT true,
    ADD COLUMN session_snapshot jsonb;

ALTER TABLE turns ADD COLUMN turn_seq bigint;
WITH ordered AS (
    SELECT t.id, row_number() OVER (
        PARTITION BY t.conversation_id ORDER BY m.seq,t.attempt_number,t.id
    ) AS seq
    FROM turns t JOIN messages m ON m.id=t.user_message_id
)
UPDATE turns t SET turn_seq=ordered.seq FROM ordered WHERE t.id=ordered.id;
UPDATE conversations c SET next_turn_seq=last.next_seq
FROM (SELECT conversation_id,max(turn_seq)+1 AS next_seq FROM turns GROUP BY conversation_id) last
WHERE c.id=last.conversation_id;
ALTER TABLE turns ALTER COLUMN turn_seq SET NOT NULL,
    ADD UNIQUE (conversation_id,turn_seq);

CREATE FUNCTION assign_conversation_turn_seq() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE conversations SET next_turn_seq=next_turn_seq+1 WHERE id=NEW.conversation_id
    RETURNING next_turn_seq-1 INTO STRICT NEW.turn_seq;
    RETURN NEW;
END $$;
CREATE TRIGGER assign_conversation_turn_seq BEFORE INSERT ON turns
    FOR EACH ROW EXECUTE FUNCTION assign_conversation_turn_seq();

-- A tombstone can invalidate old model history without appending a Turn.
-- Use a separate revision, not the SSE version (which changes for progress).
ALTER TABLE change_scopes ADD COLUMN model_history_revision bigint NOT NULL DEFAULT 0;
CREATE FUNCTION invalidate_retired_conversation_history() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE change_scopes SET model_history_revision=model_history_revision+1
    WHERE scope_kind='conversation' AND scope_id=NEW.conversation_id;
    RETURN NEW;
END $$;
CREATE TRIGGER invalidate_retired_conversation_history AFTER INSERT ON canonical_report_retirements
    FOR EACH ROW EXECUTE FUNCTION invalidate_retired_conversation_history();
