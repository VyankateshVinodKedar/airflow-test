"""Sample Airflow 3 Data Engineering pipeline for testing Marma.ai REST API integration."""

from datetime import datetime, timedelta
from airflow.sdk import dag, get_current_context, task


@dag(
    dag_id="marma_sample_de_pipeline",
    description="Sample ETL pipeline demonstrating TaskFlow, conf params, and XCom validation.",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    dagrun_timeout=timedelta(minutes=15),
    tags=["marma", "data-engineering", "test"],
)
def marma_sample_de_pipeline():
    """Extract, transform, and validate sample order records."""

    @task
    def extract_orders() -> list[dict]:
        """Load synthetic order records (uses pure stdlib so it runs on stock Airflow images)."""
        context = get_current_context()
        dag_run = context.get("dag_run")
        conf = dag_run.conf if dag_run and dag_run.conf else {}
        candidate_id = conf.get("candidate_id", "demo-candidate")

        print(f"[extract_orders] Running extraction for candidate_id={candidate_id}")
        return [
            {"order_id": "ord-101", "region": "us-east", "amount": 120.50, "status": "paid"},
            {"order_id": "ord-102", "region": "us-east", "amount": 45.00, "status": "refunded"},
            {"order_id": "ord-103", "region": "eu-west", "amount": 310.00, "status": "paid"},
            {"order_id": "ord-104", "region": "eu-west", "amount": 89.25, "status": "paid"},
            {"order_id": "ord-105", "region": "ap-south", "amount": 15.00, "status": "paid"},
        ]

    @task
    def transform_revenue(records: list[dict]) -> dict[str, float]:
        """Filter paid orders above min_amount and aggregate revenue by region."""
        context = get_current_context()
        dag_run = context.get("dag_run")
        conf = dag_run.conf if dag_run and dag_run.conf else {}
        min_amount = float(conf.get("min_amount", 20.0))

        totals: dict[str, float] = {}
        for row in records:
            if row["status"] != "paid" or row["amount"] < min_amount:
                continue
            region = row["region"]
            totals[region] = round(totals.get(region, 0.0) + row["amount"], 2)

        print(f"[transform_revenue] min_amount={min_amount} totals={totals}")
        return totals

    @task
    def validate_dq(region_totals: dict[str, float]) -> dict:
        """Verify expected business rules and emit summary metrics for grading."""
        if not region_totals:
            raise ValueError("Data quality failure: expected non-empty regional revenue totals.")
        if any(total <= 0 for total in region_totals.values()):
            raise ValueError(f"Data quality failure: non-positive regional total in {region_totals}")

        summary = {
            "regions_processed": len(region_totals),
            "grand_total": round(sum(region_totals.values()), 2),
            "breakdown": region_totals,
        }
        print(f"[validate_dq] Passed DQ checks: {summary}")
        return summary

    raw_orders = extract_orders()
    aggregated = transform_revenue(raw_orders)
    validate_dq(aggregated)


marma_sample_de_pipeline()
