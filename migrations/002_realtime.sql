-- 作用域版本锁保持到提交；序列号只在同一作用域内具有提交顺序。
CREATE TABLE change_scopes (
    scope_kind text NOT NULL,
    scope_id uuid NOT NULL,
    generation uuid NOT NULL DEFAULT gen_random_uuid(),
    version bigint NOT NULL DEFAULT 0 CHECK (version >= 0),
    floor bigint NOT NULL DEFAULT 0 CHECK (floor >= 0 AND floor <= version),
    PRIMARY KEY(scope_kind, scope_id)
);
INSERT INTO change_scopes(scope_kind,scope_id) SELECT 'conversation',id FROM conversations;
CREATE TABLE durable_changes (
    scope_kind text NOT NULL,
    scope_id uuid NOT NULL,
    version bigint NOT NULL,
    change_id uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    kind text NOT NULL,
    entity_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(scope_kind,scope_id,version),
    FOREIGN KEY(scope_kind,scope_id) REFERENCES change_scopes(scope_kind,scope_id)
);
CREATE FUNCTION record_change(p_kind text,p_scope uuid,p_event text,p_entity uuid) RETURNS void LANGUAGE plpgsql AS $$
DECLARE next_version bigint;
BEGIN
    UPDATE change_scopes SET version=version+1 WHERE scope_kind=p_kind AND scope_id=p_scope RETURNING version INTO STRICT next_version;
    INSERT INTO durable_changes(scope_kind,scope_id,version,kind,entity_id) VALUES(p_kind,p_scope,next_version,p_event,p_entity);
    -- 每范围保留最近一千条传输记录；正式业务历史不受此清理影响。
    UPDATE change_scopes SET floor=greatest(floor,next_version-1000) WHERE scope_kind=p_kind AND scope_id=p_scope;
    DELETE FROM durable_changes WHERE scope_kind=p_kind AND scope_id=p_scope AND version<=next_version-1000;
END $$;
CREATE FUNCTION conversation_scope_created() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO change_scopes(scope_kind,scope_id) VALUES('conversation',NEW.id);
    RETURN NEW;
END $$;
CREATE TRIGGER conversation_scope_created AFTER INSERT ON conversations FOR EACH ROW EXECUTE FUNCTION conversation_scope_created();
CREATE FUNCTION conversation_changed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM record_change('conversation',NEW.conversation_id,TG_ARGV[0],NEW.id);
    RETURN NEW;
END $$;
CREATE TRIGGER message_changed AFTER INSERT ON messages FOR EACH ROW EXECUTE FUNCTION conversation_changed('message.created');
CREATE TRIGGER turn_created AFTER INSERT ON turns FOR EACH ROW EXECUTE FUNCTION conversation_changed('turn.created');
CREATE TRIGGER turn_changed AFTER UPDATE ON turns FOR EACH ROW EXECUTE FUNCTION conversation_changed('turn.updated');
ALTER TABLE turns ADD COLUMN attempt_id uuid;
CREATE TABLE temporary_fragments (
    turn_id uuid NOT NULL REFERENCES turns(id),
    attempt_id uuid NOT NULL,
    sequence bigint NOT NULL,
    text text NOT NULL,
    phase text NOT NULL,
    expires_at timestamptz NOT NULL DEFAULT clock_timestamp()+interval '5 minutes',
    PRIMARY KEY(turn_id,attempt_id,sequence)
);
CREATE INDEX temporary_fragments_expiry ON temporary_fragments(expires_at);
