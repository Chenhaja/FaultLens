"""显式安装版本化业务表和固定版本原生队列表。"""
from pathlib import Path
import sysconfig

import psycopg
from procrastinate.schema import SchemaManager

from faultlens.config import Settings


def main() -> None:
    """在独立部署步骤中原子应用初始迁移。

    Raises:
        ValueError: 配置或现有版本不受支持。
        psycopg.Error: 数据库不可用或迁移失败。
    """
    settings = Settings.load()
    source = Path(__file__).resolve().parents[2] / "migrations" / "001_initial.sql"
    if not source.is_file():
        source = Path(sysconfig.get_path("data")) / "migrations" / "001_initial.sql"
    with psycopg.connect(settings.dsn) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(1919001)")
        conn.execute("CREATE TABLE IF NOT EXISTS faultlens_schema_version (version integer PRIMARY KEY)")
        rows = conn.execute("SELECT version FROM faultlens_schema_version").fetchall()
        if rows == [(1,)]:
            return
        if rows:
            raise ValueError("不支持的数据库版本")
        conn.execute(SchemaManager.get_schema())
        conn.execute(source.read_text(encoding="utf-8"))
        conn.execute("INSERT INTO faultlens_schema_version VALUES (1)")


if __name__ == "__main__":
    main()
