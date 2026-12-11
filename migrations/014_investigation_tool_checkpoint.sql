-- Persist the exact model-issued tool operation before executing it, so recovery
-- can replay that same logical call without asking the model to invent a new one.
ALTER TABLE investigations
    ADD COLUMN pending_tool_call jsonb,
    ADD COLUMN model_round integer NOT NULL DEFAULT 1 CHECK (model_round > 0);
UPDATE faultlens_schema_version SET version=14;
