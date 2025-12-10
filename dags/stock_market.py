from airflow.sdk import dag, task
from datetime import datetime
import random

@dag(
    start_date = datetime(2023, 1, 1),
    schedule = "@daily",
    catchup = False,
    tags = ["stock_market"]
)
def stock_market():
    @task
    def get_number():
        num = random.randint(1, 100)
        print(f"Generated random number: {num}")
        return num
    
    @task
    def is_even(num):
        is_even = (num%2 == 0)
        print(f"{num} is : {is_even}")

    num = get_number()
    is_even(num)

stock_market()