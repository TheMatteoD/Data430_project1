# Imports

import os
from datetime import datetime
import pandas as pd
import yaml

import psycopg2
from airflow import DAG
from airflow.operators.python import PythonOperator

# Setup & Configuration

dag = DAG(
    dag_id="etl_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule_interval="@daily",
    catchup=False,
)

DATA_DIR   = os.path.join(os.path.dirname(__file__), "..", "data")
SCHEMA_SQL = os.path.join(os.path.dirname(__file__), "..", "sql", "schema.sql")

DB_CONN = {
    "host":     os.environ.get("POSTGRES_HOST", "postgres"),
    "dbname":   os.environ.get("POSTGRES_DB",   "etl_db"),
    "user":     os.environ.get("POSTGRES_USER",  "airflow"),
    "password": os.environ.get("POSTGRES_PASSWORD", "airflow"),
}

# File Validation

EXPECTED_FILES = [
    "customers.csv", "customers.json", "customers.yaml",
    "products.csv",  "products.json",  "products.yaml",
    "orders.csv",    "orders.json",    "orders.yaml",
]

def file_validation():
    missing = []
    unreadable = []

    for filename in EXPECTED_FILES:
        filepath = os.path.join(DATA_DIR, filename)

        if not os.path.exists(filepath):
            missing.append(filename)
            continue

        try:
            open(filepath).close()
        except OSError:
            unreadable.append(filename)

    if missing:
        raise FileNotFoundError(f"Missing files: {missing}")
    if unreadable:
        raise Exception(f"Unreadable files: {unreadable}")

    print(f"file_validation passed: all {len(EXPECTED_FILES)} files present and readable")


t_file_validation = PythonOperator(
    task_id="file_validation",
    python_callable=file_validation,
    dag=dag,
)

# Database Setup

def database_setup():
    with psycopg2.connect(host=DB_CONN["host"], dbname=DB_CONN["dbname"], user=DB_CONN["user"], password=DB_CONN["password"]) as conn:
        with conn.cursor() as cur:
            with open(SCHEMA_SQL, "r") as f:
                cur.execute(f.read())
        conn.commit()
    print("database_setup complete: tables created and staging data cleared")


t_database_setup = PythonOperator(
    task_id="database_setup",
    python_callable=database_setup,
    dag=dag,
)


# Extract Data

def extract_csv():
    return {
        "customers": pd.read_csv(os.path.join(DATA_DIR, "customers.csv")).to_dict("records"),
        "products":  pd.read_csv(os.path.join(DATA_DIR, "products.csv")).to_dict("records"),
        "orders":    pd.read_csv(os.path.join(DATA_DIR, "orders.csv")).to_dict("records"),
    }


def extract_json():
    return {
        "customers": pd.read_json(os.path.join(DATA_DIR, "customers.json")).to_dict("records"),
        "products":  pd.read_json(os.path.join(DATA_DIR, "products.json")).to_dict("records"),
        "orders":    pd.read_json(os.path.join(DATA_DIR, "orders.json")).to_dict("records"),
    }


def extract_yaml():
    data = {}
    for entity in ["customers", "products", "orders"]:
        with open(os.path.join(DATA_DIR, f"{entity}.yaml")) as f:
            data[entity] = yaml.safe_load(f)
    return data


t_extract_csv = PythonOperator(
    task_id="extract_csv",
    python_callable=extract_csv,
    dag=dag,
)

t_extract_json = PythonOperator(
    task_id="extract_json",
    python_callable=extract_json,
    dag=dag,
)

t_extract_yaml = PythonOperator(
    task_id="extract_yaml",
    python_callable=extract_yaml,
    dag=dag,
)


# Load Data

def load_customers(ti):
    customers = ti.xcom_pull(task_ids="extract_csv", key="return_value")["customers"]
    with psycopg2.connect(host=DB_CONN["host"], dbname=DB_CONN["dbname"], user=DB_CONN["user"], password=DB_CONN["password"]) as conn:
        with conn.cursor() as cur:
            cur.executemany(
                """
                INSERT INTO customers
                    (customer_id, first_name, last_name, email, phone, city, registration_date, customer_type)
                VALUES
                    (%(customer_id)s, %(first_name)s, %(last_name)s, %(email)s, %(phone)s, %(city)s, %(registration_date)s, %(customer_type)s)
                """,
                customers,
            )
        conn.commit()
    print(f"load_customers complete: {len(customers)} rows inserted")


t_load_customers = PythonOperator(
    task_id="load_customers",
    python_callable=load_customers,
    dag=dag,
)


def load_products(ti):
    products = ti.xcom_pull(task_ids="extract_csv", key="return_value")["products"]
    with psycopg2.connect(host=DB_CONN["host"], dbname=DB_CONN["dbname"], user=DB_CONN["user"], password=DB_CONN["password"]) as conn:
        with conn.cursor() as cur:
            cur.executemany(
                """
                INSERT INTO products
                    (product_id, product_name, category, brand, unit_price, stock_quantity, is_active)
                VALUES
                    (%(product_id)s, %(product_name)s, %(category)s, %(brand)s, %(unit_price)s, %(stock_quantity)s, %(is_active)s)
                """,
                products,
            )
        conn.commit()
    print(f"load_products complete: {len(products)} rows inserted")


t_load_products = PythonOperator(
    task_id="load_products",
    python_callable=load_products,
    dag=dag,
)


def load_orders(ti):
    orders = ti.xcom_pull(task_ids="extract_csv", key="return_value")["orders"]
    with psycopg2.connect(host=DB_CONN["host"], dbname=DB_CONN["dbname"], user=DB_CONN["user"], password=DB_CONN["password"]) as conn:
        with conn.cursor() as cur:
            cur.executemany(
                """
                INSERT INTO orders
                    (order_id, customer_id, order_date, order_status, payment_method, total_amount, discount_amount, shipping_cost)
                VALUES
                    (%(order_id)s, %(customer_id)s, %(order_date)s, %(order_status)s, %(payment_method)s, %(total_amount)s, %(discount_amount)s, %(shipping_cost)s)
                """,
                orders,
            )
        conn.commit()
    print(f"load_orders complete: {len(orders)} rows inserted")


t_load_orders = PythonOperator(
    task_id="load_orders",
    python_callable=load_orders,
    dag=dag,
)


# Data Validation


def data_validation():
    expected = 1000
    with psycopg2.connect(host=DB_CONN["host"], dbname=DB_CONN["dbname"], user=DB_CONN["user"], password=DB_CONN["password"]) as conn:
        with conn.cursor() as cur:
            for table in ["customers", "products", "orders"]:
                cur.execute(f"SELECT COUNT(*) FROM {table}")
                count = cur.fetchone()[0]
                if count != expected:
                    raise Exception(f"{table} row count mismatch: expected {expected}, got {count}")

            cur.execute("""
                SELECT COUNT(*) FROM orders
                WHERE customer_id NOT IN (SELECT customer_id FROM customers)
            """)
            orphans = cur.fetchone()[0]
            if orphans > 0:
                raise Exception(f"data_validation failed: {orphans} orders reference invalid customers")

    print("data_validation passed: row counts and foreign keys OK")


t_data_validation = PythonOperator(
    task_id="data_validation",
    python_callable=data_validation,
    dag=dag,
)


# Completion


def completion():
    with psycopg2.connect(host=DB_CONN["host"], dbname=DB_CONN["dbname"], user=DB_CONN["user"], password=DB_CONN["password"]) as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO etl_audit (dag_name, start_time, end_time, status, records_processed)
                VALUES (%s, NOW(), NOW(), %s, %s)
            """, ("etl_pipeline", "success", 3000))
        conn.commit()
    print("completion: pipeline finished successfully, audit record written")


t_completion = PythonOperator(
    task_id="completion",
    python_callable=completion,
    dag=dag,
)


# Task Dependencies

t_file_validation >> t_database_setup >> [t_extract_csv, t_extract_json, t_extract_yaml] >> t_load_customers >> t_load_products >> t_load_orders >> t_data_validation >> t_completion
