import logging
from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

S3A_PACKAGES = "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262"
AUDIT_PACKAGES = f"{S3A_PACKAGES},org.postgresql:postgresql:42.7.3"

POSTGRES_CONN_ID = "stockmonitor_postgres"

default_args = {
    "owner": "stockmonitor",
    "retries": 1,
}


def _latest_run(trade_date):
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    return hook.get_first(
        "SELECT violation_count, total_trades FROM audit_runs "
        "WHERE trade_date = %s ORDER BY run_timestamp DESC LIMIT 1",
        parameters=(trade_date,),
    )


def _decide_alert(**context):
    row = _latest_run(context["ds"])
    violation_count = row[0] if row else 0
    return "raise_alert" if violation_count > 0 else "no_violations_found"


def _raise_alert(**context):
    trade_date = context["ds"]
    violation_count, total_trades = _latest_run(trade_date)
    # Placeholder for a real notification channel (Slack/email/PagerDuty) —
    # wire one in here once this project has somewhere to actually send it.
    logging.warning(
        "[COMPLIANCE ALERT] %s: %s symbol(s) with violations out of %s total trades. "
        "See the compliance/violations MinIO bucket for detail.",
        trade_date, violation_count, total_trades,
    )


with DAG(
    dag_id="nightly_audit_dag",
    description="Nightly compliance pipeline: data quality gate -> Spark audit join -> alert on violations",
    schedule_interval="@daily",
    start_date=datetime(2026, 7, 1),
    catchup=False,
    default_args=default_args,
    tags=["compliance", "spark", "nightly"],
) as dag:

    check_data_quality = SparkSubmitOperator(
        task_id="check_data_quality",
        application="/opt/data_quality_jobs/run_checks.py",
        conn_id="spark_default",
        packages=S3A_PACKAGES,
        application_args=["--date", "{{ ds }}"],
    )

    run_audit_job = SparkSubmitOperator(
        task_id="run_audit_job",
        application="/opt/spark_jobs/audit_job.py",
        conn_id="spark_default",
        packages=AUDIT_PACKAGES,
        application_args=["--date", "{{ ds }}"],
    )

    decide_alert = BranchPythonOperator(
        task_id="decide_alert",
        python_callable=_decide_alert,
    )

    raise_alert = PythonOperator(
        task_id="raise_alert",
        python_callable=_raise_alert,
    )

    no_violations_found = EmptyOperator(task_id="no_violations_found")

    check_data_quality >> run_audit_job >> decide_alert >> [raise_alert, no_violations_found]