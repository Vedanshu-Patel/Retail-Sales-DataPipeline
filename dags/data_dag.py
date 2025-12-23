from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import shutil
import os
import random
import csv

# Configs
NIFI_DIR = "/home/admin/project/data/"
LOCAL_DIR = "/tmp/retail_data/"

default_args = {
    'start_date': datetime(2024, 1, 1),
}

def generate_data():
    today = datetime.today().strftime('%Y-%m-%d')
    os.makedirs(LOCAL_DIR, exist_ok=True)
    
    stores = [f"S{str(i).zfill(3)}" for i in range(1, 11)]
    items = [f"I{str(i).zfill(4)}" for i in range(1, 51)]

    with open(f"{LOCAL_DIR}sales_data.csv", 'w', newline='') as file:
        writer = csv.writer(file)
        writer.writerow(["date", "store_id", "item_id", "quantity_sold", "price"])
        for _ in range(100):
            writer.writerow([today, random.choice(stores), random.choice(items), random.randint(1, 10), round(random.uniform(1.0, 100.0), 2)])

    with open(f"{LOCAL_DIR}inventory_data.csv", 'w', newline='') as file:
        writer = csv.writer(file)
        writer.writerow(["date", "store_id", "item_id", "stock"])
        for store in stores:
            for item in items:
                writer.writerow([today, store, item, random.randint(0, 200)])

def move_files():
    for filename in ["sales_data.csv", "inventory_data.csv"]:
        shutil.copy(f"{LOCAL_DIR}{filename}", f"{NIFI_DIR}{filename}")

with DAG("daily_sales_pipeline", default_args=default_args, schedule="@daily", catchup=False) as dag:

    task_generate = PythonOperator(
        task_id="generate_simulated_data",
        python_callable=generate_data
    )

    task_move = PythonOperator(
        task_id="move_to_nifi_dir",
        python_callable=move_files
    )

    task_generate >> task_move