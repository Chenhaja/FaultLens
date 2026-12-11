-- 单 Worker 已确认退出后，对独立调查执行有界续接并记录执行归属。
ALTER TABLE investigations
    ADD COLUMN worker_run_id uuid REFERENCES worker_runs(id),
    ADD COLUMN recovery_count integer NOT NULL DEFAULT 0 CHECK (recovery_count BETWEEN 0 AND 1),
    ADD COLUMN recovered_run_id uuid REFERENCES worker_runs(id);
UPDATE faultlens_schema_version SET version=13;
