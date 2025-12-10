from airflow import DAG
from datetime import datetime
from airflow.providers.standard.operators.python import PythonOperator 
import random
      
def get_number(**context):
        ti = context['ti']
        num = random.randint(1, 100)
        ti.xcom_push(key="random_num",value=num)
        print(f"Generated random number: {num}")
    
def is_even(**context):
    ti = context['ti']
    num = ti.xcom_pull(key="random_num",task_ids='get_number')
    is_even = (num%2 == 0)
    print(f"{num} is : {is_even}")

with DAG(
    dag_id = "operator_demo",
    start_date = datetime(2023, 1, 1),
    schedule = "@daily",
    catchup = False,
    tags = ["operator_demo"]
) as dag:
    
    generate_number = PythonOperator(
        task_id = "get_number",
        python_callable = get_number
    )
    check_even = PythonOperator(
        task_id = "is_even",
        python_callable = is_even
    )
    
    generate_number >> check_even