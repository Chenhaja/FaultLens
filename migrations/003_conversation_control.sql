-- 接收身份只记录已接受的提交；拒收不消耗身份或重试资格。
ALTER TABLE turns ADD COLUMN submission_id uuid;
ALTER TABLE turns ADD COLUMN submission_fingerprint text;
ALTER TABLE turns ADD CONSTRAINT unique_submission UNIQUE(conversation_id,submission_id);
ALTER TABLE turns ADD COLUMN retry_of uuid REFERENCES turns(id);
ALTER TABLE turns ADD COLUMN attempt_number integer NOT NULL DEFAULT 1 CHECK (attempt_number > 0);
ALTER TABLE turns ADD CONSTRAINT unique_message_attempt UNIQUE(user_message_id,attempt_number);
ALTER TABLE turns DROP CONSTRAINT turns_status_check;
ALTER TABLE turns ADD CONSTRAINT turns_status_check CHECK (status IN ('queued','running','cancelling','cancelled','succeeded','failed'));
DROP INDEX one_active_turn;
CREATE UNIQUE INDEX one_active_turn ON turns(conversation_id) WHERE status IN ('queued','running','cancelling');
