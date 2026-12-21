-- 单机监督证明与业务执行身份分离；不保存 PID，不以心跳/锁释放认定死亡。
CREATE TABLE worker_runs (
    id uuid PRIMARY KEY,
    supervisor_id uuid,
    child_started boolean NOT NULL DEFAULT false,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    exited_at timestamptz,
    exit_code integer,
    reconciled_at timestamptz,
    CHECK ((exited_at IS NULL) = (exit_code IS NULL)),
    CHECK (reconciled_at IS NULL OR exited_at IS NOT NULL)
);
-- 未取得退出证明或者尚未完成清理时，整个普通会话队列拒绝另一个执行进程。
CREATE UNIQUE INDEX one_unreconciled_worker ON worker_runs ((true)) WHERE reconciled_at IS NULL;
ALTER TABLE turns ADD COLUMN worker_run_id uuid REFERENCES worker_runs(id);
ALTER TABLE turns ADD COLUMN recovery_count integer NOT NULL DEFAULT 0 CHECK (recovery_count BETWEEN 0 AND 1);
ALTER TABLE turns ADD COLUMN recovered_run_id uuid REFERENCES worker_runs(id);
