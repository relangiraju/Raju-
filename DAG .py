from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator

from google.cloud import bigquery


# -------------------------------
# Configuration
# -------------------------------

proj_id = 'raju-frist'
task_id = 101

dataset_id = 'raju-frist.dummy_dataset'


# -------------------------------
# Default Arguments
# -------------------------------

default_args = {
    'start_date': datetime(2024, 1, 1),
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=1)
}


# -------------------------------
# Python Function
# -------------------------------

def create_ds():

    client = bigquery.Client(project=proj_id)

    dataset = bigquery.Dataset(dataset_id)

    dataset = client.create_dataset(
        dataset,
        exists_ok=True,
        timeout=30
    )

    print(f"Dataset created: {dataset.full_dataset_id}")

def createtb():
    client = bigquery.Client()
    table_id = "raju-frist.dummy_dataset.dummy_column"
    schema = [
    bigquery.SchemaField("dummy_string", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("dummy_string_01", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("dummy_int", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("dummy_time", "DATETIME", mode="REQUIRED")]
    table = bigquery.Table(table_id, schema=schema)
    table = client.create_table(table)

# -------------------------------
# DAG Definition
# -------------------------------

with DAG(
    dag_id='Dummy_Operator_DAG',
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule='@daily',
    catchup=False
) as dag:

    start = EmptyOperator(
        task_id='start'
    )

    create_bucket = BashOperator(
        task_id='create_bucket',
        bash_command='gsutil mb gs://dummy_bucket_thr_airflow'
    )

    copy_data = BashOperator(
        task_id='copydata',
        bash_command='gsutil cp gs://rani_bucket1/data_repurchase_product_11-03-2022.CSV gs://dummy_bucket_thr_airflow'
    )

    create_dataset = PythonOperator(
        task_id='create_dataset',
        python_callable=create_ds
    )

    create_table = PythonOperator(
        task_id='create_table',
        python_callable=createtb
    )

    end = EmptyOperator(
        task_id='end'
    )


# -------------------------------
# Task Dependencies
# -------------------------------

start >> create_bucket >> copy_data >> create_dataset >> create_table >> end
