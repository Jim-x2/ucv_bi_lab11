
from datetime import datetime

from airflow import DAG

from airflow.providers.amazon.aws.operators.glue import GlueJobOperator


with DAG(
    dag_id="products_orchestration_dag",
    description="Orquestacion Bronze a Silver y Silver a Gold",
    start_date=datetime(2026, 12, 6),
    schedule=None,
    catchup=False,
    tags=["laboratorio14", "glue", "iceberg"],
) as dag:

    bronze_to_silver = GlueJobOperator(
        task_id="bronze_to_silver",
        job_name="products-bronze-to-silver",
        aws_conn_id="aws_floci",
        region_name="us-east-1",
        wait_for_completion=True,
        verbose=True,
    )

    silver_to_gold = GlueJobOperator(
        task_id="silver_to_gold",
        job_name="products-silver-to-gold",
        aws_conn_id="aws_floci",
        region_name="us-east-1",
        wait_for_completion=True,
        verbose=True,
    )

    bronze_to_silver >> silver_to_gold
