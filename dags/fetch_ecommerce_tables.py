"""Simple Airflow 3 DAG to list all tables in the `ecommerce` RDS database via PgBouncer."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

import psycopg2
from airflow.sdk import BaseHook, dag, get_current_context, task


def _connect_pgbouncer(conn_id: str, dbname: str, sslmode: str | None = None):
    """Open a psycopg2 connection through PgBouncer using an Airflow Connection."""
    conn_cfg = BaseHook.get_connection(conn_id)
    if not conn_cfg.host or not conn_cfg.login:
        raise ValueError(f"Connection '{conn_id}' must define both host and login.")

    extra = conn_cfg.extra_dejson
    kwargs: dict[str, Any] = {
        "host": conn_cfg.host,
        "port": int(conn_cfg.port or 6432),
        "dbname": dbname,
        "user": conn_cfg.login,
        "sslmode": str(sslmode or extra.get("sslmode") or "prefer"),
        "connect_timeout": 10,
    }
    if conn_cfg.password:
        kwargs["password"] = conn_cfg.password
    return psycopg2.connect(**kwargs)


@dag(
    dag_id="fetch_ecommerce_tables",
    description="Fetch and log all user tables in the ecommerce database via PgBouncer.",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    dagrun_timeout=timedelta(minutes=5),
    tags=["marma", "ecommerce", "pgbouncer"],
)
def fetch_ecommerce_tables():
    """Query `information_schema.tables` on the `e_commerce` database."""

    @task
    def list_ecommerce_tables() -> dict[str, Any]:
        """Return and log all non-system tables/views in `ecommerce`."""
        context = get_current_context()
        dag_run = context.get("dag_run")
        conf = dict(dag_run.conf) if dag_run and dag_run.conf else {}

        conn_id = str(conf.get("conn_id", "pgbouncer_rds_iam"))
        dbname = str(conf.get("dbname", "e_commerce"))
        sslmode = conf.get("sslmode")

        conn = _connect_pgbouncer(conn_id=conn_id, dbname=dbname, sslmode=sslmode)
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT
                            t.table_schema,
                            t.table_name,
                            t.table_type,
                            COALESCE(s.n_live_tup, 0) AS approx_rows
                        FROM information_schema.tables AS t
                        LEFT JOIN pg_stat_user_tables AS s
                            ON s.schemaname = t.table_schema
                           AND s.relname = t.table_name
                        WHERE t.table_schema NOT IN ('pg_catalog', 'information_schema')
                        ORDER BY t.table_schema, t.table_name;
                        """
                    )
                    rows = cur.fetchall()
        finally:
            conn.close()

        tables = [
            {
                "schema": schema,
                "table": table_name,
                "type": table_type,
                "approx_rows": int(approx_rows),
            }
            for schema, table_name, table_type, approx_rows in rows
        ]

        print(f"[list_ecommerce_tables] Found {len(tables)} table(s)/view(s) in '{dbname}':")
        for tbl in tables:
            print(f"  - {tbl['schema']}.{tbl['table']} ({tbl['type']}, ~{tbl['approx_rows']} rows)")

        return {
            "database": dbname,
            "table_count": len(tables),
            "tables": tables,
        }

    list_ecommerce_tables()


fetch_ecommerce_tables()
