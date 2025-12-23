from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import pdfplumber
import pandas as pd

PDF_PATH = "/opt/airflow/data/pdf_data_sample.pdf"

def extract_pdf_table(PDF_PATH):
    data = []
    with pdfplumber.open(PDF_PATH) as pdf:
        for page in pdf.pages:
            tables = page.extract_tables()
            for table in tables:
                # Skip header row and iterate over data rows
                for row in table[1:]:
                    if len(row) >= 4:
                        # Extract values assuming order: id, name, amount, processed_date
                        id_, name, amount, processed_date = row[:4]
                        try:
                            amount = float(amount)
                        except (ValueError, TypeError):
                            amount = None
                        data.append({
                            'id': id_,
                            'name': name,
                            'amount': amount,
                            'processed_date': processed_date
                        })
    return data

def load_to_db(ti):
    rows = ti.xcom_pull(task_ids="extract_pdf")
    hook = PostgresHook(postgres_conn_id="postgres_default")

    for row in rows:
        name = row.get("name")
        amount = row.get("amount")
        processed_date = row.get("processed_date")

        hook.run(
            """
            INSERT INTO pdf_data (name, amount, processed_date)
            VALUES (%s, %s, %s)
            """,
            parameters=(name, amount, processed_date)
        )

with DAG(
    dag_id="pdf_beginner_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False
) as dag:

    extract = PythonOperator(
        task_id="extract_pdf",
        python_callable=extract_pdf_table,
        op_args=[PDF_PATH],
    )

    load = PythonOperator(
        task_id="load_to_db",
        python_callable=load_to_db
    )

    extract >> load
