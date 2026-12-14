"""每进程独立的 PostgreSQL 连接池。"""
from typing import Any

from psycopg import Connection
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from faultlens.config import Settings


def create_pool(settings: Settings) -> ConnectionPool[Connection[dict[str, Any]]]:
    """创建当前进程专属连接池并检查显式迁移版本。

    Args:
        settings: 已校验的部署配置。

    Returns:
        已就绪的连接池。

    Raises:
        ValueError: 数据库版本不受支持。
        psycopg.Error: 数据库访问失败。
    """
    pool: ConnectionPool[Connection[dict[str, Any]]] = ConnectionPool(settings.dsn, min_size=1, max_size=4, kwargs={"row_factory": dict_row}, open=True)
    try:
        pool.wait(timeout=10)
        with pool.connection() as conn:
            rows = conn.execute("SELECT version FROM faultlens_schema_version").fetchall()
            if rows != [{"version": 21}]:
                raise ValueError("需要显式执行支持版本的数据库迁移")
    except BaseException:
        pool.close()
        raise
    return pool
