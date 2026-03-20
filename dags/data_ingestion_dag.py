"""
UK Bank Data Ingestion DAG
Demonstrates Apache Airflow (MWAA) pipeline orchestration for banking data estate.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.trigger_rule import TriggerRule
import logging

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "data-platform-team",
    "depends_on_past": False,
    "email": ["data-platform-oncall@bank.internal"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
}


def validate_source_data(**context):
    """Validate incoming data meets schema and quality rules."""
    conf = context.get("dag_run").conf or {}
    bucket = conf.get("bucket", "ukbank-data-landing-zone")
    key = conf.get("key", "incoming/sample.csv")
    logger.info(f"Validating source data: s3://{bucket}/{key}")

    # Simulate validation logic
    validation_checks = {
        "schema_valid": True,
        "row_count": 15000,
        "null_rate": 0.02,
        "duplicate_rate": 0.001,
    }

    for check, result in validation_checks.items():
        logger.info(f"Validation check [{check}]: {result}")

    if validation_checks["null_rate"] > 0.05:
        raise ValueError(f"Data quality failure: null rate {validation_checks['null_rate']} exceeds threshold")

    context["task_instance"].xcom_push(key="validation_result", value=validation_checks)
    logger.info("Source data validation PASSED")
    return validation_checks


def extract_and_transform(**context):
    """Extract data from source and apply transformations."""
    ti = context["task_instance"]
    validation = ti.xcom_pull(task_ids="validate_source", key="validation_result")
    logger.info(f"Processing {validation['row_count']} validated records")

    transform_result = {
        "records_processed": validation["row_count"],
        "records_written": int(validation["row_count"] * 0.998),
        "transform_duration_ms": 4200,
        "output_path": "s3://ukbank-data-processed/daily/2024-01-15/batch_001.parquet",
    }

    context["task_instance"].xcom_push(key="transform_result", value=transform_result)
    logger.info(f"Transform complete: {transform_result['records_written']} records written")
    return transform_result


def load_to_warehouse(**context):
    """Load transformed data to data warehouse."""
    ti = context["task_instance"]
    transform = ti.xcom_pull(task_ids="extract_transform", key="transform_result")
    logger.info(f"Loading {transform['records_written']} records to warehouse")

    load_result = {
        "table": "fact_transactions",
        "rows_inserted": transform["records_written"],
        "load_duration_ms": 8100,
        "status": "success",
    }

    context["task_instance"].xcom_push(key="load_result", value=load_result)
    logger.info(f"Warehouse load complete: {load_result['rows_inserted']} rows inserted")
    return load_result


def send_slo_metrics(**context):
    """Emit pipeline SLO metrics to CloudWatch."""
    ti = context["task_instance"]
    load = ti.xcom_pull(task_ids="load_warehouse", key="load_result")
    logger.info(f"Publishing SLO metrics for run: {context['run_id']}")

    metrics = {
        "pipeline_success": 1.0,
        "total_records": load["rows_inserted"],
        "end_to_end_duration_ms": 14300,
    }

    logger.info(f"SLO metrics published: {metrics}")
    return metrics


def handle_pipeline_failure(**context):
    """Execute incident runbook on pipeline failure."""
    dag_run = context["dag_run"]
    logger.error(f"Pipeline FAILED for run: {dag_run.run_id}")
    logger.info("Executing incident runbook: escalate to data-platform-oncall")
    # In production: trigger PagerDuty, post to Slack, create JIRA ticket


with DAG(
    dag_id="data_ingestion_dag",
    default_args=DEFAULT_ARGS,
    description="Banking data ingestion pipeline — validate, transform, load",
    schedule_interval="0 6 * * *",  # Daily at 06:00 UTC
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["data-platform", "ingestion", "banking"],
    doc_md="""
    ## Data Ingestion Pipeline
    Processes daily data files from the landing zone bucket,
    validates quality, transforms to Parquet, and loads to the warehouse.
    **SLO**: 98% success rate, <15 min end-to-end latency.
    """,
) as dag:

    start = DummyOperator(task_id="start")

    validate_source = PythonOperator(
        task_id="validate_source",
        python_callable=validate_source_data,
        provide_context=True,
    )

    extract_transform = PythonOperator(
        task_id="extract_transform",
        python_callable=extract_and_transform,
        provide_context=True,
    )

    load_warehouse = PythonOperator(
        task_id="load_warehouse",
        python_callable=load_to_warehouse,
        provide_context=True,
    )

    publish_metrics = PythonOperator(
        task_id="publish_slo_metrics",
        python_callable=send_slo_metrics,
        provide_context=True,
    )

    failure_handler = PythonOperator(
        task_id="failure_handler",
        python_callable=handle_pipeline_failure,
        provide_context=True,
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    end = DummyOperator(
        task_id="end",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # DAG topology
    start >> validate_source >> extract_transform >> load_warehouse >> publish_metrics >> end
    [validate_source, extract_transform, load_warehouse] >> failure_handler
