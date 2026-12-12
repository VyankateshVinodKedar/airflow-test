"""Airflow 3 test DAG for PgBouncer connectivity and transactional ETL SQL.

Supports both:
- PgBouncer server-side RDS IAM auth with client `trust` or password auth (`iam=false`,
  compatible with stock `apache/airflow:3.2.2` via `psycopg2` without a custom Docker image), and
- Client-side AWS RDS IAM auth token generation (`iam=true`, using `boto3` + IRSA / EKS Pod Identity).
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta
import os
from typing import Any

from airflow.sdk import BaseHook, dag, get_current_context, task

try:
    import psycopg  # psycopg v3 (present in custom Dockerfile)

    _PSYCOPG_MAJOR = 3
except ImportError:
    import psycopg2  # psycopg2 (bundled in stock apache/airflow:3.2.2)

    _PSYCOPG_MAJOR = 2


def _get_run_conf() -> dict[str, Any]:
    """Return dag_run.conf or an empty dict when not triggered with parameters."""
    context = get_current_context()
    dag_run = context.get("dag_run")
    return dict(dag_run.conf) if dag_run and dag_run.conf else {}


def _as_bool(value: Any, default: bool) -> bool:
    """Coerce Airflow Connection extra / dag_run.conf boolean values uniformly."""
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


@contextmanager
def _transaction(conn: Any) -> Iterator[None]:
    """Run statements inside a single transaction across psycopg3 and psycopg2."""
    if _PSYCOPG_MAJOR == 3:
        with conn.transaction():
            yield
    else:
        with conn:
            yield


@contextmanager
def _pgbouncer_connection() -> Iterator[tuple[Any, dict[str, Any]]]:
    """Open a Postgres connection to PgBouncer (trust, password, or RDS IAM token auth)."""
    conf = _get_run_conf()
    conn_id = str(conf.get("conn_id", "pgbouncer_rds_iam"))
    conn_cfg = BaseHook.get_connection(conn_id)
    extra = conn_cfg.extra_dejson

    connect_host = conf.get("pgbouncer_host") or conn_cfg.host
    if not connect_host:
        raise ValueError(f"Connection '{conn_id}' is missing 'host' (PgBouncer service or RDS Proxy).")
    if not conn_cfg.login:
        raise ValueError(f"Connection '{conn_id}' is missing 'login' (PostgreSQL role username).")

    connect_port = int(conf.get("pgbouncer_port") or conn_cfg.port or 6543)
    dbname = str(conf.get("dbname") or conn_cfg.schema or "postgres")
    use_iam = _as_bool(conf.get("use_iam", extra.get("iam")), default=False)

    sign_host = str(conf.get("rds_iam_sign_host") or extra.get("rds_iam_sign_host") or connect_host)
    sign_port = int(conf.get("rds_iam_sign_port") or extra.get("rds_iam_sign_port") or connect_port)
    region = str(
        conf.get("aws_region")
        or extra.get("region_name")
        or os.environ.get("AWS_REGION")
        or os.environ.get("AWS_DEFAULT_REGION")
        or "ap-south-1"
    )

    password: str | None
    if use_iam:
        import boto3

        rds_client = boto3.client("rds", region_name=region)
        password = rds_client.generate_db_auth_token(
            DBHostname=sign_host,
            Port=sign_port,
            DBUsername=conn_cfg.login,
        )
        auth_mode = "iam_token"
    elif conn_cfg.password:
        password = conn_cfg.password
        auth_mode = "password"
    else:
        # PgBouncer `trust` auth (or server-side IAM upstream without client password)
        password = None
        auth_mode = "trust"

    connect_kwargs: dict[str, Any] = {
        "host": connect_host,
        "port": connect_port,
        "dbname": dbname,
        "user": conn_cfg.login,
        "sslmode": str(conf.get("sslmode") or extra.get("sslmode") or "prefer"),
        "connect_timeout": 10,
    }
    if password is not None:
        connect_kwargs["password"] = password
    if _PSYCOPG_MAJOR == 3:
        # Disable server-side prepared statements so PgBouncer `pool_mode = transaction` stays safe.
        connect_kwargs["prepare_threshold"] = None
    if extra.get("sslrootcert"):
        connect_kwargs["sslrootcert"] = str(extra["sslrootcert"])

    metadata = {
        "conn_id": conn_id,
        "psycopg_major": _PSYCOPG_MAJOR,
        "connect_host": connect_host,
        "connect_port": connect_port,
        "sign_host": sign_host,
        "sign_port": sign_port,
        "region": region,
        "iam_enabled": use_iam,
        "auth_mode": auth_mode,
    }
    if _PSYCOPG_MAJOR == 3:
        with psycopg.connect(**connect_kwargs) as conn:
            yield conn, metadata
    else:
        conn = psycopg2.connect(**connect_kwargs)
        try:
            yield conn, metadata
        finally:
            conn.close()


@dag(
    dag_id="pgbouncer_token_test_pipeline",
    description="Test AWS RDS IAM token connectivity and transactional ETL SQL via PgBouncer.",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    dagrun_timeout=timedelta(minutes=10),
    tags=["marma", "pgbouncer", "rds-iam", "test"],
)
def pgbouncer_token_test_pipeline():
    """Verify RDS IAM token authentication through PgBouncer and run sample SQL pipeline queries."""

    @task
    def verify_pgbouncer_iam_auth() -> dict[str, Any]:
        """Verify live PostgreSQL session identity, server endpoint, and list existing tables through PgBouncer."""
        with _pgbouncer_connection() as (conn, meta):
            with _transaction(conn):
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT current_user, current_database(), "
                        "inet_server_addr()::text, inet_server_port(), version();"
                    )
                    row = cur.fetchone()
                    if not row:
                        raise RuntimeError("Empty response from PostgreSQL identity query via PgBouncer.")

                    cur.execute(
                        """
                        SELECT table_schema, table_name, table_type
                        FROM information_schema.tables
                        WHERE table_schema NOT IN ('pg_catalog', 'information_schema')
                        ORDER BY table_schema, table_name
                        LIMIT 100;
                        """
                    )
                    tables = [
                        {"schema": schema, "table": name, "type": ttype}
                        for schema, name, ttype in cur.fetchall()
                    ]

        print(f"[verify_pgbouncer_iam_auth] Found {len(tables)} table(s)/view(s) in '{row[1]}':")
        for tbl in tables:
            print(f"  - {tbl['schema']}.{tbl['table']} ({tbl['type']})")

        result = {
            **meta,
            "db_user": row[0],
            "database": row[1],
            "backend_ip": row[2],
            "backend_port": row[3],
            "pg_version": row[4],
            "table_count": len(tables),
            "tables": tables,
        }
        print(f"[verify_pgbouncer_iam_auth] Connected: {result}")
        return result

    @task
    def run_pipeline_queries(auth_info: dict[str, Any]) -> dict[str, Any]:
        """Run an end-to-end transactional SQL ETL inside one transaction (safe for transaction pooling)."""
        conf = _get_run_conf()
        min_amount = float(conf.get("min_amount", 20.0))
        candidate_id = str(conf.get("candidate_id", "demo-candidate"))

        with _pgbouncer_connection() as (conn, _):
            # Keep TEMP TABLE creation and queries inside one transaction so PgBouncer
            # keeps a single backend Postgres connection pinned for the entire unit of work.
            with _transaction(conn):
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        CREATE TEMP TABLE temp_pgbouncer_orders (
                            order_id TEXT PRIMARY KEY,
                            region TEXT NOT NULL,
                            amount NUMERIC(10, 2) NOT NULL,
                            status TEXT NOT NULL
                        ) ON COMMIT DROP;
                        """
                    )
                    cur.executemany(
                        "INSERT INTO temp_pgbouncer_orders (order_id, region, amount, status) "
                        "VALUES (%s, %s, %s, %s);",
                        [
                            ("ord-101", "us-east", 120.50, "paid"),
                            ("ord-102", "us-east", 45.00, "refunded"),
                            ("ord-103", "eu-west", 310.00, "paid"),
                            ("ord-104", "eu-west", 89.25, "paid"),
                            ("ord-105", "ap-south", 15.00, "paid"),
                        ],
                    )
                    cur.execute(
                        """
                        SELECT region, ROUND(SUM(amount), 2)::float AS total_revenue
                        FROM temp_pgbouncer_orders
                        WHERE status = 'paid' AND amount >= %s
                        GROUP BY region
                        ORDER BY region;
                        """,
                        (min_amount,),
                    )
                    breakdown = {region: total for region, total in cur.fetchall()}

        result = {
            "candidate_id": candidate_id,
            "connected_user": auth_info["db_user"],
            "min_amount": min_amount,
            "breakdown": breakdown,
        }
        print(f"[run_pipeline_queries] Aggregated revenue via PgBouncer: {result}")
        return result

    @task
    def validate_dq(pipeline_result: dict[str, Any]) -> dict[str, Any]:
        """Validate aggregated SQL outputs and return summary metrics via XCom."""
        breakdown = pipeline_result.get("breakdown", {})
        if not breakdown:
            raise ValueError("DQ failure: expected non-empty regional totals from PgBouncer query.")
        if any(total <= 0 for total in breakdown.values()):
            raise ValueError(f"DQ failure: non-positive regional total in {breakdown}")

        summary = {
            "candidate_id": pipeline_result["candidate_id"],
            "connected_user": pipeline_result["connected_user"],
            "regions_processed": len(breakdown),
            "grand_total": round(sum(breakdown.values()), 2),
            "breakdown": breakdown,
        }
        print(f"[validate_dq] Passed PgBouncer DQ checks: {summary}")
        return summary

    auth_info = verify_pgbouncer_iam_auth()
    pipeline_out = run_pipeline_queries(auth_info)
    validate_dq(pipeline_out)


pgbouncer_token_test_pipeline()
