from airflow import DAG
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from datetime import datetime

with DAG(
    dag_id="etl_job_poc",
    schedule="@daily",
    start_date=datetime(2025,1,1),
    catchup=False
):

    read_raw_files = GlueJobOperator(
        task_id="read_raw_files",
        job_name="source-to-stage",
        region_name="us-east-1",
        aws_conn_id="aws"
    )

    read_orders = GlueJobOperator(
        task_id="read_orders",
        job_name="read_orders_airflow_poc",
        script_location="include/read_stage_file.py",
        s3_bucket="glue-bookmark-poc-ab",
        region_name="us-east-1",
        iam_role_name="airflow-atl-poc-ab-role",
        create_job_kwargs={
            "GlueVersion": "4.0",
            "NumberOfWorkers": 2,
            "WorkerType": "G.1X"
        },
        aws_conn_id="aws"
    )

    read_orders_2 = GlueJobOperator(
        task_id="read_orders_2",
        job_name="read_orders_airflow_poc",
        script_location="include/read_stage_file.py",
        s3_bucket="glue-bookmark-poc-ab",
        region_name="us-east-1",
        iam_role_name="airflow-atl-poc-ab-role",
        create_job_kwargs={
            "GlueVersion": "4.0",
            "NumberOfWorkers": 2,
            "WorkerType": "G.1X"
        },
        aws_conn_id="aws"
    )
    
    read_raw_files >> [read_orders, read_orders_2]
