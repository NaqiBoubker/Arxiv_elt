from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import sys

# Make project modules visible inside Docker
sys.path.append('/opt/airflow')

# Imports from your project
from ingestion.fetch_papers import PaperFetcher
from ingestion.validation import validate_paper   # your function name
from casandra.insert_papers import insert_papers
from scripts.export_to_parquet import export_to_parquet


# -------------------------
# Tasks
# -------------------------

def fetch_task(**context):
    fetcher = PaperFetcher()
    papers = fetcher.fetch_papers()
    context['ti'].xcom_push(key='papers', value=papers)


def validate_task(**context):
    papers = context['ti'].xcom_pull(task_ids='fetch', key='papers')

    # IMPORTANT: your function name is validate_paper (singular)
    valid_papers = validate_paper(papers)

    context['ti'].xcom_push(key='valid_papers', value=valid_papers)


def store_task(**context):
    valid_papers = context['ti'].xcom_pull(
        key='valid_papers',
        task_ids='validate'
    )

    insert_papers(valid_papers)


def export_task():
    export_to_parquet()


# -------------------------
# DAG Definition
# -------------------------

with DAG(
    dag_id='arxiv_pipeline',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['arxiv', 'elt']
) as dag:

    fetch = PythonOperator(
        task_id='fetch',
        python_callable=fetch_task
    )

    validate = PythonOperator(
        task_id='validate',
        python_callable=validate_task
    )

    store = PythonOperator(
        task_id='store',
        python_callable=store_task
    )

    export = PythonOperator(
        task_id='export',
        python_callable=export_task
    )

    # Pipeline order
    fetch >> validate >> store >> export