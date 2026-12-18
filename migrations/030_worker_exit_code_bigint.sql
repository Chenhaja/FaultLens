ALTER TABLE worker_runs ALTER COLUMN exit_code TYPE bigint;
UPDATE faultlens_schema_version SET version=30;
