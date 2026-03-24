from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from datetime import datetime

with DAG(
    dag_id="postgres_example",
    start_date=datetime(2024, 1, 1),
    schedule_interval="*/10 * * * *", # "@daily",
    catchup=False, # for testing: prevents Airflow from running tons of past jobs
) as dag:

    create_table = PostgresOperator(
        task_id="create_table",
        postgres_conn_id="tutorial_pg_conn",
        sql="""
        CREATE TABLE IF NOT EXISTS test_table (
            id SERIAL PRIMARY KEY,
            name TEXT
        );
        """,
    )

    insert_data = PostgresOperator(
        task_id="insert_data",
        postgres_conn_id="tutorial_pg_conn",
        sql="""
        INSERT INTO test_table (name)
        VALUES (concat('run_', now()));
        """,
    )

    create_table >> insert_data