"""显式安装版本化业务表和固定版本原生队列表。"""
from pathlib import Path
import sysconfig

import psycopg
from procrastinate.schema import SchemaManager

from faultlens.config import Settings


def main() -> None:
    """在独立部署步骤中原子顺序应用版本化增量迁移。

    Raises:
        ValueError: 配置或现有版本不受支持。
        psycopg.Error: 数据库不可用或迁移失败。
    """
    settings = Settings.load()
    directory = Path(__file__).resolve().parents[2] / "migrations"
    if not directory.is_dir():
        directory = Path(sysconfig.get_path("data")) / "migrations"
    with psycopg.connect(settings.dsn) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(1919001)")
        conn.execute("CREATE TABLE IF NOT EXISTS faultlens_schema_version (version integer PRIMARY KEY)")
        rows = conn.execute("SELECT version FROM faultlens_schema_version").fetchall()
        version = rows[0][0] if rows else 0
        if not 0 <= version <= 57 or len(rows) > 1:
            raise ValueError("不支持的数据库版本")
        if version == 0:
            conn.execute(SchemaManager.get_schema())
            conn.execute((directory / "001_initial.sql").read_text(encoding="utf-8"))
            conn.execute("INSERT INTO faultlens_schema_version VALUES (1)")
        for target, filename in ((2, "002_realtime.sql"), (3, "003_conversation_control.sql"), (4, "004_worker_exit.sql"), (5, "005_investigations.sql"), (6, "006_prometheus_evidence.sql"), (7, "007_loki_evidence.sql"), (8, "008_tempo_evidence.sql"), (9, "009_investigation_supplements.sql"), (10, "010_cross_session_references.sql"), (11, "011_investigation_waiting_user.sql"), (12, "012_independent_reference_lineage.sql"), (13, "013_investigation_recovery.sql"), (14, "014_investigation_tool_checkpoint.sql"), (15, "015_evidence_retention.sql"), (16, "016_supplement_receipts.sql"), (17, "017_conversation_context_summary.sql"), (18, "018_tcp_tls_authorization.sql"), (19, "019_tcp_tls_recovery.sql"), (20, "020_http_health_authorization.sql"), (21, "021_http_health_checks.sql"), (22, "022_restore_observation_tool_names.sql"), (23, "023_observed_topology.sql"), (24, "024_service_mapping_versions.sql"), (25, "025_bounded_topology_refresh.sql"), (26, "026_rcaeval_tool_names.sql"), (27, "027_rcaeval_predictions.sql"), (28, "028_investigation_evidence_connection.sql"), (29, "029_rcaeval_case_results.sql"), (30, "030_worker_exit_code_bigint.sql"), (31, "031_remove_tool_name_check.sql"), (32, "032_tool_call_lifecycle.sql"), (33, "033_responsiveness_progress.sql"), (34, "034_turn_investigation_views.sql"), (35, "035_react_turn_recovery.sql"), (36, "036_preserve_legacy_handoff.sql"), (37, "037_turn_tool_wal.sql"), (38, "038_investigation_turn_ownership.sql"), (39, "039_canonical_report_retirements.sql"), (40, "040_turn_recovery_frontier.sql"), (41, "041_turn_evidence_retirements.sql"), (42, "042_turn_service_mapping_receipts.sql"), (43, "043_turn_topology_refresh.sql"), (44, "044_failed_turn_assistant_notice.sql"), (45, "045_conversation_probe_authorizations.sql"), (46, "046_conversation_tcp_tls_reservations.sql"), (47, "047_conversation_http_health_reservations.sql"), (48, "048_canonical_turn_supplements.sql"), (49, "049_successive_turn_supplements.sql"), (50, "050_tcp_tls_dispatch_admission.sql"), (51, "051_http_health_dispatch_admission.sql"), (52, "052_turn_interruption_and_tool_intent.sql"), (53, "053_tool_progress.sql"), (54, "054_conversation_sessions.sql"), (55, "055_tool_progress_display.sql"), (56, "056_turn_result_grouping.sql"), (57, "057_turn_tool_trajectory.sql")):
            if version < target:
                conn.execute((directory / filename).read_text(encoding="utf-8"))
                conn.execute("UPDATE faultlens_schema_version SET version=%s", (target,))


if __name__ == "__main__":
    main()
