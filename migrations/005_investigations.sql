-- 独立调查、不可变来源关联、报告与原子模型交接。
ALTER TABLE messages ADD CONSTRAINT messages_conversation_id_id_unique UNIQUE(conversation_id,id);
ALTER TABLE turns ADD CONSTRAINT turns_source_ownership_unique UNIQUE(conversation_id,user_message_id,id);
CREATE TABLE investigations (
    id uuid PRIMARY KEY,
    conversation_id uuid REFERENCES conversations(id),
    source_message_id uuid REFERENCES messages(id),
    source_turn_id uuid UNIQUE REFERENCES turns(id),
    request_id uuid NOT NULL,
    request_fingerprint text NOT NULL,
    job_id bigint NOT NULL UNIQUE REFERENCES procrastinate_jobs(id),
    status text NOT NULL CHECK (status IN ('queued','running','waiting_user','recovering','cancelling','completed_conclusive','completed_inconclusive','failed','cancelled')),
    draft jsonb,
    model_context jsonb NOT NULL,
    failure_code text,
    failure_message text,
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((conversation_id IS NULL) = (source_message_id IS NULL)),
    CHECK ((conversation_id IS NULL) = (source_turn_id IS NULL)),
    CHECK (status != 'failed' OR (failure_code IS NOT NULL AND failure_message IS NOT NULL)),
    UNIQUE(request_id),
    UNIQUE(conversation_id,source_message_id,id),
    FOREIGN KEY(conversation_id,source_message_id) REFERENCES messages(conversation_id,id),
    FOREIGN KEY(conversation_id,source_message_id,source_turn_id) REFERENCES turns(conversation_id,user_message_id,id)
);
CREATE UNIQUE INDEX one_open_investigation_per_conversation
    ON investigations(conversation_id)
    WHERE conversation_id IS NOT NULL AND status IN ('queued','running','waiting_user','recovering','cancelling');
CREATE TABLE investigation_reports (
    id uuid PRIMARY KEY,
    investigation_id uuid NOT NULL UNIQUE REFERENCES investigations(id),
    content jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE turns ADD COLUMN investigation_id uuid REFERENCES investigations(id);
ALTER TABLE turns ADD CONSTRAINT turn_investigation_ownership_fk
    FOREIGN KEY(conversation_id,user_message_id,investigation_id)
    REFERENCES investigations(conversation_id,source_message_id,id);
ALTER TABLE turns DROP CONSTRAINT turns_status_check;
ALTER TABLE turns ADD CONSTRAINT turns_status_check CHECK (status IN ('queued','running','cancelling','cancelled','succeeded','failed','handed_off'));
ALTER TABLE turns DROP CONSTRAINT turns_check;
ALTER TABLE turns ADD CONSTRAINT turns_handoff_check CHECK (
    (status = 'succeeded') = (assistant_message_id IS NOT NULL AND response IS NOT NULL)
    AND (status = 'handed_off') = (investigation_id IS NOT NULL)
);
CREATE FUNCTION protect_investigation_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'investigation identity is immutable' USING ERRCODE = '23514';
    END IF;
    IF (NEW.conversation_id,NEW.source_message_id,NEW.source_turn_id,NEW.request_id,NEW.request_fingerprint)
       IS DISTINCT FROM
       (OLD.conversation_id,OLD.source_message_id,OLD.source_turn_id,OLD.request_id,OLD.request_fingerprint) THEN
        RAISE EXCEPTION 'investigation source and request identity are immutable' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER investigation_identity_immutable BEFORE UPDATE OR DELETE ON investigations
    FOR EACH ROW EXECUTE FUNCTION protect_investigation_identity();

CREATE FUNCTION investigation_changed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.conversation_id IS NOT NULL THEN
        PERFORM record_change('conversation',NEW.conversation_id,TG_ARGV[0],NEW.id);
    END IF;
    RETURN NEW;
END $$;
CREATE FUNCTION investigation_report_changed() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE parent_conversation uuid;
BEGIN
    SELECT conversation_id INTO parent_conversation FROM investigations WHERE id=NEW.investigation_id;
    IF parent_conversation IS NOT NULL THEN
        PERFORM record_change('conversation',parent_conversation,'investigation.reported',NEW.id);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER investigation_changed AFTER INSERT OR UPDATE ON investigations
    FOR EACH ROW EXECUTE FUNCTION investigation_changed('investigation.updated');
CREATE TRIGGER investigation_report_changed AFTER INSERT ON investigation_reports
    FOR EACH ROW EXECUTE FUNCTION investigation_report_changed();
UPDATE faultlens_schema_version SET version=5;
