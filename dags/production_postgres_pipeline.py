from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime
import logging

# -----------------------------------------
# PRODUCT ELEMENT: DAG default arguments
# These control retry behavior and ownership
# -----------------------------------------
DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 2,  # PRODUCT FEATURE: automatic retry on failure
}

# -----------------------------------------
# PRODUCT ELEMENT: PythonOperator task
# Used to run custom Python logic as a task
# -----------------------------------------
def extract():
    """
    PRODUCT CONCEPT: Extract step
    Simulates data extraction
    """
    data = ["apple", "banana", "cherry"]

    if not data:
        raise ValueError("No data extracted")

    logging.info(f"Extracted: {data}")
    return data  # PRODUCT FEATURE: XCom (data passed to next task)


# -----------------------------------------
# PRODUCT ELEMENT: Task context + XCom
# This function pulls data from previous task via XCom
# -----------------------------------------
def transform(ti):
    """
    PRODUCT CONCEPT: Transform step
    """
    data = ti.xcom_pull(task_ids="extract")  # PRODUCT: XCom pull

    if not isinstance(data, list):
        raise TypeError("Expected list from extract")

    transformed = []

    for item in data:
        if item is None:
            continue
        transformed.append(item.strip().upper())

    if not transformed:
        raise ValueError("No valid transformed data")

    logging.info(f"Transformed: {transformed}")
    return transformed  # PRODUCT: push to XCom


# -----------------------------------------
# PRODUCT ELEMENT: Dynamic SQL generation
# This builds SQL at runtime based on upstream data
# -----------------------------------------
def build_insert_sql(ti):
    """
    PRODUCT CONCEPT: Dynamic SQL + XCom usage
    """
    data = ti.xcom_pull(task_ids="transform")  # PRODUCT: XCom

    values = ", ".join([f"('{x}')" for x in data])

    # PRODUCT FEATURE: Idempotent insert using SQL
    sql = f"""
    INSERT INTO fruits (name)
    VALUES {values}
    ON CONFLICT (name) DO NOTHING;
    """

    logging.info(f"Generated SQL: {sql}")
    return sql


# -----------------------------------------
# PRODUCT ELEMENT: DAG definition
# This defines the workflow, schedule, and execution rules
# -----------------------------------------
with DAG(
    dag_id="production_grade_postgres_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="*/10 * * * *",  # every 10 minutes; "@daily",  # PRODUCT: Airflow scheduler trigger
    catchup=False,      # PRODUCT: avoids backfilling old runs
    default_args=DEFAULT_ARGS,
    tags=["production", "etl"],
) as dag:

    # -----------------------------------------
    # PRODUCT ELEMENT: SQLExecuteQueryOperator
    # Used to run SQL directly against a database
    # -----------------------------------------
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="tutorial_pg_conn",  # PRODUCT: Airflow Connection reference
        sql="""
        CREATE TABLE IF NOT EXISTS fruits (
            name TEXT PRIMARY KEY
        );
        """,
    )

    # -----------------------------------------
    # PRODUCT ELEMENT: PythonOperator
    # Executes Python function as a task
    # -----------------------------------------
    extract_task = PythonOperator(
        task_id="extract",
        python_callable=extract,
    )

    transform_task = PythonOperator(
        task_id="transform",
        python_callable=transform,
    )

    build_sql_task = PythonOperator(
        task_id="build_insert_sql",
        python_callable=build_insert_sql,
    )

    # -----------------------------------------
    # PRODUCT ELEMENT: SQLExecuteQueryOperator with Jinja templating
    # Uses XCom to dynamically inject SQL at runtime
    # -----------------------------------------
    load_task = SQLExecuteQueryOperator(
        task_id="load_to_postgres",
        conn_id="tutorial_pg_conn",
        sql="{{ ti.xcom_pull(task_ids='build_insert_sql') }}",  # PRODUCT: templating + XCom
    )

    # -----------------------------------------
    # PRODUCT ELEMENT: Task dependencies (DAG graph)
    # Defines execution order
    # -----------------------------------------
    create_table >> extract_task >> transform_task >> build_sql_task >> load_task