ALTER TABLE investigation_supplements
    ADD COLUMN status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','in_flight','included','not_included')),
    ADD COLUMN inclusion_model_round integer,
    ADD COLUMN status_reason text,
    ADD COLUMN request_id uuid;
ALTER TABLE investigations
    ADD COLUMN supplement_seq bigint NOT NULL DEFAULT 0,
    ADD COLUMN pending_supplement_request_id uuid;
UPDATE investigation_supplements s
SET status='not_included',status_reason='legacy_no_durable_inclusion_receipt'
FROM investigations i
WHERE i.id=s.investigation_id
  AND i.status NOT IN ('queued','running','waiting_user','recovering','cancelling');
UPDATE faultlens_schema_version SET version=16;
