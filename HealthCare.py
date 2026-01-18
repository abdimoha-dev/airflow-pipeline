from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sensors.filesystem import FileSensor
import pandas as pd
import os
import json

@dag(
    start_date=datetime(2025, 8, 29),
    schedule='@weekly',
    description="Move patient data from csv to postgres DB",
    tags=["Engineers", "patients"],
    catchup=False,
    max_active_runs=1,
)
def patient_etl_dag():


    @task
    def print_hello():
        print("Hello, Airflow! Processing patient data pipeline.")
        return "Hello Everybody"

    @task
    def extract_and_transform(greetings: str):
        print("Task 2 : ", greetings)
        csv_path = '/home/moha/dataEngineering/data/healthcare_dataset.csv'
        if not os.path.exists(csv_path):
            raise FileNotFoundError(f"CSV file not found at {csv_path}")
        df = pd.read_csv(csv_path)
        
        df['Discharge Date'] = pd.to_datetime(df['Discharge Date'], errors='coerce')
        df['Age'] = pd.to_numeric(df['Age'], errors='coerce').fillna(0).astype(int)
        df['Hospital'] = df['Hospital'].astype(str).str.replace(',', ' ')
        
        temp_path = '/home/moha/dataEngineering/data/transformed_patients.csv'
        os.makedirs(os.path.dirname(temp_path), exist_ok=True)
        df.to_csv(temp_path, index=False)
        print(f"Transformed {len(df)} records. Sample: {df.head(1).to_string()}")
        return temp_path

    @task
    def create_patients_table():
        hook = PostgresHook(postgres_conn_id='local_postgres')
        conn = hook.get_conn()
        cursor = conn.cursor()
        create_table_sql = """
        CREATE TABLE IF NOT EXISTS patients (
            name VARCHAR(100),
            age INT,
            gender VARCHAR(10),
            blood_type VARCHAR(3),
            medical_condition VARCHAR(50),
            date_of_admission DATE,
            doctor VARCHAR(100),
            hospital VARCHAR(100),
            insurance VARCHAR(50),
            billing_amount DECIMAL(10,2), 
            room_number FLOAT,
            admission_type VARCHAR(20),
            discharge_date DATE,
            medication VARCHAR(50),
            test_results VARCHAR(20)
        );
        """
        cursor.execute(create_table_sql)
        conn.commit()
        print("Patients table created successfully.")

    @task
    def load_data_to_postgres():
        hook = PostgresHook(postgres_conn_id='local_postgres')
        conn = hook.get_conn()
        cursor = conn.cursor()
        with open('/home/moha/dataEngineering/data/transformed_patients.csv', 'r') as f:
            next(f)  # Skip header row
            cursor.copy_from(f, 'patients', sep=',', null='')
        conn.commit()
        print("Data loaded successfully into patients table.")

    @task
    def query_patients():
        hook = PostgresHook(postgres_conn_id='local_postgres')
        query_sql = """
        SELECT medical_condition, SUM(billing_amount) as total_billing
        FROM patients
        GROUP BY medical_condition;
        """
        results = hook.get_records(query_sql)
        print(f"Query results: {results}")
        return results  # Push results to XCom

    @task
    def print_results(return_value):
        print("Raw Results:", return_value, "Type:", type(return_value))

        if not return_value:
            print("No results returned from query.")
            return

        # Results from PostgresHook.get_records are already a list of tuples
        for condition, bill in return_value:
            print(f"Condition: {condition}, Total Billing: {bill}")

    # Define tasks
    task_hello = print_hello()
    task_extract_transform = extract_and_transform(task_hello)
    task_create_table = create_patients_table()
    task_load_data = load_data_to_postgres()
    task_query = query_patients()
    task_print_results = print_results(task_query)

    # Set dependencies
    task_hello >> task_extract_transform >> task_create_table >> task_load_data >> task_query >> task_print_results

patient_etl_dag()