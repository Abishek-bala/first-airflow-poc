from airflow.decorators import dag, task
from pendulum import datetime
import requests

API = "https://bored-api.appbrewery.com/random"

@dag(
    start_date=datetime(2025,11,1),
    schedule="@daily",
    tags=["activity"],
    catchup=False
)
def find_activity():
    @task
    def get_activity():
        r = requests.get(API,timeout=10)
        print(f"Response status: {r.json()["activity"]}")
        return r.json()
    
    @task
    def print_activity(activity):
        print(f"Suggested activity: {activity["activity"]}")

    activity = get_activity()
    print_activity(activity)



find_activity()