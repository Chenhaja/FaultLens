-- Persist the user's missing-information question before exposing waiting_user.
ALTER TABLE investigations ADD COLUMN waiting_question jsonb;
UPDATE faultlens_schema_version SET version=11;
